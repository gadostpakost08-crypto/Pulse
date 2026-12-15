"""ПУЛЬС • Telegram. Одна очередь, четыре слота, время Алматы."""
import asyncio
import json
import logging
import os
import secrets
import signal
import sqlite3
import time
from collections import Counter
from contextlib import suppress, contextmanager
from datetime import datetime, timedelta, timezone

import aiohttp
from aiohttp import web

ZONE = timezone(timedelta(hours=5))
PERIOD = 7200
GRACE = 900
GAP = 1.1


def now():
    return int(time.time())


def next_slot(t):
    return ((t + 18000) // PERIOD + 1) * PERIOD - 18000


def stamp(t):
    return datetime.fromtimestamp(t, ZONE).strftime("%d.%m  %H:%M")


def countdown(t):
    h, r = divmod(max(0, int(t)), 3600)
    m, s = divmod(r, 60)
    return f"{h:02}:{m:02}:{s:02}"


def dump(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


class BusyDB(Exception):
    pass


class DB:
    def __init__(self, url, bot_id, owner):
        self.pg = url.startswith(("postgres://", "postgresql://"))
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row
            self.conn = psycopg.connect(url, autocommit=True, row_factory=dict_row,
                                        connect_timeout=8, options="-c statement_timeout=8000")
            if not self.one("SELECT pg_try_advisory_lock(?) AS ok", bot_id)["ok"]:
                self.conn.close()
                raise BusyDB()
        elif url.startswith("sqlite:///") and not os.getenv("RAILWAY_SERVICE_ID"):
            self.conn = sqlite3.connect(url[10:], isolation_level=None)
            self.conn.row_factory = sqlite3.Row
            self.q("PRAGMA journal_mode=WAL")
        else:
            raise RuntimeError("Нужен DATABASE_URL отдельной PostgreSQL")
        try:
            self.initialize(bot_id,owner)
        except Exception:
            self.conn.close()
            raise

    def initialize(self,bot_id,owner):
        with self.tx():
            for sql in [
                """CREATE TABLE IF NOT EXISTS pulse_settings(
                    id INT PRIMARY KEY, bot BIGINT, owner_id BIGINT, due BIGINT, cursor_id BIGINT)""",
                "CREATE TABLE IF NOT EXISTS pulse_posts(n INT PRIMARY KEY, body TEXT NOT NULL)",
                """CREATE TABLE IF NOT EXISTS pulse_rooms(
                    cid BIGINT PRIMARY KEY, title TEXT, consent INT, selected INT)""",
                """CREATE TABLE IF NOT EXISTS pulse_runs(
                    slot BIGINT PRIMARY KEY, batch TEXT, note TEXT, reported INT DEFAULT 0)""",
                """CREATE TABLE IF NOT EXISTS pulse_jobs(
                    slot BIGINT, cid BIGINT, n INT, state TEXT, mid BIGINT, detail TEXT,
                    ready BIGINT, PRIMARY KEY(slot,cid,n))""",
                "CREATE INDEX IF NOT EXISTS pulse_wait ON pulse_jobs(state,slot,cid,n)",
                "CREATE INDEX IF NOT EXISTS pulse_reports ON pulse_runs(reported,slot)"
            ]:
                self.q(sql)
            self.q("INSERT INTO pulse_settings VALUES(1,?,?,0,0) ON CONFLICT DO NOTHING", bot_id, owner)
            info = self.settings()
            if (info['bot'], info['owner_id']) != (bot_id, owner):
                raise RuntimeError("Эта база уже привязана к другому боту или владельцу")
            self.q("UPDATE pulse_jobs SET state='unknown',detail='Перезапуск при отправке' WHERE state='sending'")

    def q(self, sql, *args):
        return self.conn.execute(sql.replace("?", "%s") if self.pg else sql, args)

    def all(self, sql, *args):
        return [dict(x) for x in self.q(sql, *args).fetchall()]

    def one(self, sql, *args):
        row = self.q(sql, *args).fetchone()
        return dict(row) if row is not None else None

    @contextmanager
    def tx(self):
        if self.pg:
            with self.conn.transaction():
                yield
        else:
            self.q("BEGIN IMMEDIATE")
            with self.conn:
                yield

    def settings(self):
        return self.one("SELECT * FROM pulse_settings WHERE id=1")

    def posts(self):
        return {str(r['n']): json.loads(r['body']) for r in self.all("SELECT * FROM pulse_posts ORDER BY n")}

    def save(self, n, post):
        assert n in range(1, 5)
        self.q("""INSERT INTO pulse_posts VALUES(?,?) ON CONFLICT(n)
                  DO UPDATE SET body=excluded.body""", n, dump(post))

    def rooms(self):
        return self.all("SELECT * FROM pulse_rooms ORDER BY selected DESC,title,cid")

    def active(self):
        return [r for r in self.rooms() if r['consent'] and r['selected']]

    def room(self, cid):
        return self.one("SELECT * FROM pulse_rooms WHERE cid=?", cid)

    def consent(self, cid, title, value):
        with self.tx():
            if value:
                self.q("""INSERT INTO pulse_rooms VALUES(?,?,1,0) ON CONFLICT(cid)
                          DO UPDATE SET consent=1,title=excluded.title""", cid, title[:60])
            else:
                self.q("UPDATE pulse_rooms SET consent=0,selected=0 WHERE cid=?", cid)
                self.cancel(cid)

    def cancel(self, cid=None):
        sql = "UPDATE pulse_jobs SET state='skip',detail='Отключено' WHERE state='wait'"
        if cid is None:
            self.q(sql)
        else:
            self.q(sql+" AND cid=?",cid)

    def select(self, cid, enabled):
        with self.tx():
            self.q("UPDATE pulse_rooms SET selected=? WHERE cid=? AND consent=1",int(enabled), cid)
            if not enabled:
                self.cancel(cid)

    def start(self, t):
        if self.settings()["due"] or len(self.posts()) != 4 or not self.active():
            return False
        self.q("UPDATE pulse_settings SET due=? WHERE id=1", next_slot(t))
        return True

    def pause(self):
        with self.tx():
            self.q("UPDATE pulse_settings SET due=0 WHERE id=1")
            self.cancel()

    def tick(self, t):
        due = self.settings()['due']
        if not due:
            return
        if t >= due:
            with self.tx():
                batch, rooms = self.posts(), self.active()
                current = next_slot(t)-PERIOD
                if due < current:
                    self.q("INSERT INTO pulse_runs(slot,batch,note) VALUES(?,?,?) ON CONFLICT DO NOTHING",
                           due,"{}",f"Простой. Пропущено циклов до {stamp(current)} · {(current-due)//PERIOD}")
                note = ("Окно в 15 минут истекло" if t >= current+GRACE else
                        "Нет включённых чатов" if not rooms else "Нужно 4 поста" if len(batch)!=4 else "")
                created = self.q("INSERT INTO pulse_runs(slot,batch,note) VALUES(?,?,?) ON CONFLICT DO NOTHING",
                                 current, dump(batch), note)
                if created.rowcount and not note:
                    for room in rooms:
                        for n in range(1,5):
                            self.q("INSERT INTO pulse_jobs VALUES(?,?,?,'wait',NULL,'',?)",
                                   current,room["cid"],n,current)
                self.q("UPDATE pulse_settings SET due=? WHERE id=1",next_slot(t))
                self.q("DELETE FROM pulse_jobs WHERE slot<?",t-90*86400)
                self.q("DELETE FROM pulse_runs WHERE slot<?",t-90*86400)
        self.q("UPDATE pulse_jobs SET state='skip',detail='Время истекло' WHERE state='wait' AND slot<=?",t-GRACE)

    def report(self, slot):
        run = self.one("SELECT note FROM pulse_runs WHERE slot=?", slot)
        jobs = self.all("""SELECT j.*,r.title FROM pulse_jobs j LEFT JOIN pulse_rooms r ON r.cid=j.cid
                           WHERE j.slot=? ORDER BY j.cid,j.n""",slot)
        counts=Counter(j["state"] for j in jobs)
        lines=[f"ПУЛЬС   /   {stamp(slot)}  Алматы", run['note'] or
               f"Опубликовано {counts['sent']} из {len(jobs)}"]
        icons = dict(sent="✓",wait="·",sending="…",fail="×",unknown="?",skip="–")
        for cid in dict.fromkeys(j["cid"] for j in jobs):
            rows=[j for j in jobs if j["cid"]==cid]
            lines.append((rows[0]["title"] or str(cid))+"   "+"  ".join(icons[j["state"]] for j in rows))
            for reason in dict.fromkeys(x["detail"] for x in rows if x["detail"]):
                lines.append("   "+reason)
        if counts['unknown']:
            lines.append("?  Нет подтверждения. Проверь чат вручную, автоматически не повторяю.")
        return "\n".join(lines)[:3500]


class Failure(Exception):
    def __init__(self, code, retry=0, detail=""):
        self.code,self.retry,self.detail=code,retry,detail


class Telegram:
    def __init__(self,session,token):
        self.http=session
        self.url="https://api.telegram.org/bot"+token+"/"

    async def __call__(self,method,**body):
        try:
            async with self.http.post(self.url+method,json=body,timeout=aiohttp.ClientTimeout(
                    total=35 if method=="getUpdates" else 16)) as resp:
                data=await resp.json(content_type=None)
            if not data.get("ok"):
                raise Failure(data.get("error_code",502),data.get("parameters",{}).get("retry_after",0),
                              data.get("description","")[:120])
            return data["result"]
        except aiohttp.ClientConnectorError as exc:
            # Соединение не установлено. Запрос с постом не дошёл до Telegram.
            raise Failure(-1,8) from exc
        except (aiohttp.ClientError,TimeoutError,ValueError,KeyError,AttributeError) as exc:
            raise Failure(0) from exc


def parse(msg):
    if msg.get("media_group_id") or msg.get("has_protected_content"):
        raise ValueError("Пришли отдельный пост без альбома и защиты копирования.")
    params={}
    if msg.get("text"):
        method="sendMessage"
        params["text"]=msg["text"]
        if msg.get("link_preview_options"):
            params["link_preview_options"]=msg["link_preview_options"]
    else:
        kind=next((k for k in ("animation","video","photo") if msg.get(k)),None)
        if not kind:
            raise ValueError("Подойдут текст, фото, видео или GIF.")
        method="send"+kind.capitalize()
        item=msg[kind][-1] if kind=="photo" else msg[kind]
        params[kind]=item["file_id"]
        for k in ("caption","has_spoiler","show_caption_above_media"):
            if k in msg:
                params[k]=msg[k]
    for field in ("entities","caption_entities"):
        if msg.get(field):
            params[field]=msg[field]
    return {"method":method,"params":params}


def emoji_ids(data):
    return [(e["offset"],e.get("custom_emoji_id")) for field in ("entities","caption_entities")
            for e in data.get(field,[]) if e["type"]=="custom_emoji"]


def button(text,key):
    return {"text":text,"callback_data":key}


BACK=[button("‹  Главная","home")]

class Bot:
    def __init__(self,db,api,owner,me):
        self.db,self.api,self.owner,self.me=db,api,owner,me
        self.form=None
        self.heartbeat=self.polled=time.monotonic()
        self.clock=None

    async def tell(self,text,rows=None,cid=None,mid=None):
        data=dict(chat_id=cid or self.owner,text=text,link_preview_options={"is_disabled":True})
        if rows:
            data["reply_markup"]={"inline_keyboard":rows}
        if mid:
            try:
                return await self.api("editMessageText",message_id=mid,**data)
            except Failure as e:
                if "not modified" in e.detail:
                    return
                if e.code!=400:
                    raise
        return await self.api("sendMessage",**data)

    async def publish(self,cid,p):
        return await self.api(p["method"],chat_id=cid,**p["params"])

    def dashboard(self):
        due=self.db.settings()["due"]
        t=now()
        when=(f"Следующая публикация  ·  {stamp(due)}\nОсталось  {countdown(due-t)}" if due else
              "Расписание на паузе")
        return (f"ПУЛЬС    /    {'В ЭФИРЕ' if due else 'ПАУЗА'}\n\n"
                f"Посты   {len(self.db.posts())} / 4     •     Чаты   {len(self.db.active())}\n"
                "Каждые 2 часа  ·  Алматы\n\n"+when,
                [[button("Посты","posts"),button("Чаты","rooms:0")],
                 [button("Предпросмотр","preview"),button("Таймер","clock")],
                 [button("Остановить","pause") if due else button("Запустить","start")],
                 [button("Отчёты","reports"),button("Помощь","help")]])

    async def group(self,msg,cmd):
        if cmd not in ("/enable","/disable","/status"):
            return
        cid=msg["chat"]["id"]
        uid=msg.get("from",{}).get("id")
        if msg.get('sender_chat') or not uid:
            return await self.tell("Для настройки отправь команду от личного аккаунта администратора.", cid=cid)
        admins=await self.api("getChatAdministrators",chat_id=cid)
        if uid not in [a["user"]["id"] for a in admins if a["status"] in ("creator","administrator")]:
            return
        title=msg["chat"].get("title",str(cid))
        if cmd=="/status":
            r=self.db.room(cid)
            state=("Включено" if r and r["selected"] else "Разрешено, ждём выбора владельца"
                   if r and r["consent"] else "Выключено")
            return await self.tell(state+". Пачка из 4 постов каждые 2 часа. Отключить — /disable.",cid=cid)
        enabled=cmd=="/enable"
        if not enabled and not self.db.room(cid):
            return await self.tell("Рассылка уже отключена.",cid=cid)
        self.db.consent(cid,title,enabled)
        with suppress(Failure):
            await self.tell(("Администратор разрешил публикации" if enabled else "Публикации отключены")+
                            f"\n{title}\nID  {cid}",[[button("Чаты","rooms:0")]])
        await self.tell("Администратор разрешил 4 поста каждые 2 часа, круглосуточно. "
                        "Для остановки отправь /disable." if enabled else "Рассылка отключена.",cid=cid)

    async def handle(self,update):
        if "my_chat_member" in update:
            change=update["my_chat_member"]
            new=change["new_chat_member"]
            cid=change["chat"]["id"]
            if self.db.room(cid) and (new["status"] in ("left","kicked") or
                new["status"]=="restricted" and not new.get("can_send_messages")):
                self.db.consent(cid,"",False)
                await self.tell(f"Доступ к чату {cid} отозван. Публикации отключены.")
            return
        cb=update.get("callback_query")
        msg=cb.get("message",{}) if cb else update.get("message",{})
        chat=msg.get("chat",{})
        uid=(cb or msg).get("from",{}).get("id")
        text=msg.get("text","").strip()
        cmd=text.split()[0] if text.startswith("/") else ""
        name,_,target=cmd.partition("@")
        if target and target.lower()!=self.me["username"].lower():
            return
        if not cb and chat.get("type") in ("group","supergroup"):
            return await self.group(msg,name.lower())
        allowed=uid==self.owner==chat.get("id") and chat.get("type")=="private"
        if cb:
            with suppress(Failure):
                await self.api("answerCallbackQuery",callback_query_id=cb["id"],
                               text="" if allowed else "Только владелец")
        if not allowed:
            return
        if cb:
            return await self.screen(cb.get("data",""),msg["message_id"])
        commands={"/start":"home","/cancel":"home","/menu":"home","/posts":"posts",
                  "/chats":"rooms:0","/preview":"preview","/pause":"pause","/timer":"clock",
                  "/help":"help","/reports":"reports","/run":"start"}
        if name.lower() in commands and cmd==text:
            return await self.screen(commands[name.lower()])
        if not self.form or self.form[0]!="input":
            return await self.tell("Выбери номер поста в /posts.")
        n=self.form[1]
        try:
            post=parse(msg)
        except ValueError as e:
            return await self.tell(str(e))
        try:
            result=await self.publish(self.owner,post)
        except Failure:
            return await self.tell("Telegram не принял пост. Проверь формат и пришли его ещё раз. Старый пост сохранён.")
        if emoji_ids(post["params"])!=emoji_ids(result):
            return await self.tell("Telegram изменил Premium-эмодзи. Проверь Premium владельца и пришли пост заново. Старый сохранён.")
        nonce=secrets.token_hex(6)
        self.form=("save",n,nonce,post)
        await self.tell(f"Пост {n}   /   Предпросмотр выше\n\nСохранить для следующего цикла?",
                        [[button("Сохранить","save:"+nonce),button("Отмена","posts")]])

    async def screen(self,key,mid=None):
        old=self.form
        if key.startswith(("save:","go:")) and (not old or old[0]!=key.split(":")[0] or old[2]!=key.split(":")[1]):
            return await self.tell("Кнопка устарела. Используй /menu.")
        self.form=None
        self.clock=None
        db=self.db
        rows=[BACK]
        if key=="posts":
            posts=db.posts()
            kinds={"sendPhoto":"Фото","sendMessage":"Текст","sendVideo":"Видео","sendAnimation":"GIF"}
            text="ПУЛЬС   /   ПОСТЫ\n\nВыбери слот. Замена не остановит расписание."
            rows=[[button(f"{n}   ·   "+kinds.get(posts.get(str(n),{}).get("method"),"Добавить"),f"edit:{n}")]
                  for n in range(1,5)]+[[button("Посмотреть все","preview")],BACK]
        elif key in ("edit:1","edit:2","edit:3","edit:4"):
            n=int(key[-1])
            self.form=("input",n)
            text=f"ПОСТ   /   {n}\n\nПришли одно сообщение с текстом, фото, видео или GIF. Подпись добавь сразу к файлу."
            rows=[[button("Отмена","posts")]]
        elif key.startswith("save:"):
            db.save(old[1],old[3])
            text=f"✓  Пост {old[1]} сохранён. Заполнено {len(db.posts())} из 4."
            rows=[[button("К постам","posts"),button("Предпросмотр","preview")],BACK]
        elif key=="preview":
            posts=db.posts()
            for n,post in posts.items():
                try:
                    await self.publish(self.owner,post)
                except Failure:
                    return await self.tell(f"Не удалось показать пост {n}. Проверь его в /posts.",[BACK])
                await asyncio.sleep(GAP)
            return await self.tell(f"Предпросмотр   ·   {len(posts)} / 4\nПубликаций в чаты не было.",
                                   [[button("Изменить","posts")],BACK])
        elif key.startswith(("rooms:","pick:")):
            if key.startswith("pick:"):
                _,cid,flag,page=key.split(":")
                db.select(int(cid),flag=="1")
            page=max(0,int(key.split(":")[-1]))
            rooms=[r for r in db.rooms() if r["consent"]]
            pages=max(1,(len(rooms)+5)//6)
            page=min(page,pages-1)
            text=("ПУЛЬС   /   ЧАТЫ\n\nАдминистратор группы разрешает публикации командой "
                  f"/enable@{self.me['username']}, отзывает разрешение через /disable@{self.me['username']}.\n\n"
                  "✓  Выбранные чаты получат следующую пачку при работающем расписании. "
                  "Нажми на чат, чтобы изменить выбор.")
            if not rooms:
                text+="\n\nПока нет разрешений."
            part=rooms[page*6:page*6+6]
            rows=[[button(("✓ " if r["selected"] else "○ ")+r["title"][:27]+f" · {str(r['cid'])[-5:]}",
                          f"pick:{r['cid']}:{1-r['selected']}:{page}")] for r in part]
            arrows=[]
            if page: arrows.append(button("‹",f"rooms:{page-1}"))
            if page+1<pages: arrows.append(button("›",f"rooms:{page+1}"))
            if arrows: rows.append(arrows)
            rows += [[button("Обновить","rooms:0")],BACK]
        elif key=="start":
            if db.settings()["due"]:
                return await self.screen("home",mid)
            if len(db.posts())!=4 or not db.active():
                return await self.tell("Нужны четыре поста и хотя бы один разрешённый чат с галочкой.",
                                       [[button("Посты","posts"),button("Чаты","rooms:0")],BACK],mid=mid)
            nonce=secrets.token_hex(6)
            self.form=("go",dump([db.posts(),db.active()]),nonce)
            text=("Запустить круглосуточную рассылку?\n\nКаждые 2 часа по 4 поста. Первое окно  ·  "+
                  stamp(next_slot(now()))+" по Алматы.\n\n"+"\n".join(r["title"] for r in db.active())[:2500])
            rows=[[button("Подтвердить запуск","go:"+nonce)],BACK]
        elif key.startswith("go:"):
            if old[1]!=dump([db.posts(),db.active()]) or not db.start(now()):
                return await self.tell("Настройки изменились. Проверь /menu.")
            return await self.screen("home",mid)
        elif key=="pause":
            db.pause()
            text="На паузе. Уже начатый запрос может завершиться. Опубликованные сообщения остаются."
        elif key=="clock":
            due=db.settings()["due"]
            text=self.timer_text(due)
            rows=[[button("Обновить","clock")],BACK]
            sent=await self.tell(text,rows,mid=mid)
            if due:
                self.clock=(mid or sent["message_id"],now()+300)
            return
        elif key=="reports":
            runs=db.all("SELECT slot FROM pulse_runs ORDER BY slot DESC LIMIT 10")
            text="ПУЛЬС   /   Последние 10 циклов" if runs else "Пока нет публикаций."
            rows=[[button(stamp(r["slot"]),f"run:{r['slot']}")] for r in runs]+[BACK]
        elif key.startswith("run:"):
            slot=int(key[4:])
            text=db.report(slot) if db.one("SELECT slot FROM pulse_runs WHERE slot=?",slot) else "Отчёт удалён по сроку хранения."
            rows=[[button("‹  Отчёты","reports")],BACK]
        elif key=="help":
            text=("ПУЛЬС   /   Как начать\n\n1. В /posts заполни четыре слота и сохрани каждый пост.\n"
                  f"2. В группе администратор отправляет /enable@{self.me['username']}.\n"
                  "3. В /chats выбери чаты. Проверь /preview и подтверди /run.\n\n"
                  "Публикации в 00, 02, 04 … 22 по Алматы. /pause ставит всё на паузу. "
                  "Отключить одну группу можно в ней через /disable.\n\n"
                  "Отчёт   ✓ опубликован   × ошибка   – пропуск   ? нет подтверждения   · ожидание")
        else:
            text,rows=self.dashboard()
        await self.tell(text,rows,mid=mid)

    def timer_text(self,due):
        return ("ТАЙМЕР   /   Алматы\n\n"+stamp(due)+"\nДо публикации   "+countdown(due-now())+
                "\n\nОбновляется раз в 5 секунд в течение 5 минут." if due else "Расписание на паузе.")

    async def deliver(self,slot,cid):
        db=self.db
        posts=json.loads(db.one("SELECT batch FROM pulse_runs WHERE slot=?",slot)["batch"])
        while True:
            job=db.one("SELECT * FROM pulse_jobs WHERE slot=? AND cid=? AND state='wait' ORDER BY n LIMIT 1",slot,cid)
            t=now()
            if not job or t>=slot+GRACE:
                return
            if job["ready"]>t:
                await asyncio.sleep(min(5,job["ready"]-t))
                continue
            n=job["n"]
            changed=db.q("""UPDATE pulse_jobs SET state='sending',detail=''
                WHERE slot=? AND cid=? AND n=? AND state='wait'
                AND EXISTS(SELECT 1 FROM pulse_rooms WHERE cid=? AND selected=1 AND consent=1)
                AND EXISTS(SELECT 1 FROM pulse_settings WHERE due>0)""",slot,cid,n,cid)
            if not changed.rowcount:
                return
            state,detail,mid,ready="sent","",None,t
            revoked=False
            try:
                result=await self.publish(cid,posts[str(n)])
                mid=result.get("message_id")
                if not mid:
                    state,detail="unknown","Telegram не вернул ID"
                elif emoji_ids(posts[str(n)]["params"])!=emoji_ids(result):
                    detail=f"№{n} · изменены Premium-эмодзи"
            except Failure as e:
                if e.code in (429,-1):
                    state,detail,ready="wait","Ожидание повтора",now()+max(2,e.retry)+1
                elif e.code==0 or e.code>=500:
                    state,detail="unknown",f"№{n} · нет подтверждения Telegram"
                else:
                    state,detail="fail",f"№{n} · {e.code} {e.detail}"
                    revoked=e.code==403 or any(x in e.detail.lower() for x in (
                        "not enough rights","chat not found","bot was kicked","bot is not a member"))
            with db.tx():
                r=db.room(cid)
                if state=="wait" and (not r["selected"] or not r["consent"] or not db.settings()["due"]):
                    state,detail="skip","Отключено"
                db.q("""UPDATE pulse_jobs SET state=?,mid=?,detail=?,ready=?
                        WHERE slot=? AND cid=? AND n=?""",state,mid,detail,ready,slot,cid,n)
                if revoked:
                    db.q("UPDATE pulse_rooms SET consent=0,selected=0 WHERE cid=?",cid)
                    db.cancel(cid)
            if revoked:
                return
            await asyncio.sleep(GAP)

    async def scheduler(self):
        work={}
        try:
            while True:
                for key,task in list(work.items()):
                    if task.done():
                        task.result()
                        del work[key]
                t=now()
                self.db.tick(t)
                for r in self.db.all("SELECT DISTINCT slot,cid FROM pulse_jobs WHERE state='wait'"):
                    key=(r['slot'],r['cid'])
                    if key not in work:
                        work[key]=asyncio.create_task(self.deliver(*key))
                self.heartbeat=time.monotonic()
                await asyncio.sleep(max(.03,1.005-time.time()%1))
        finally:
            for task in work.values():
                task.cancel()
            await asyncio.gather(*work.values(),return_exceptions=True)

    async def reports(self):
        while True:
            item=self.db.one("""SELECT slot FROM pulse_runs r WHERE reported=0 AND NOT EXISTS(
                SELECT 1 FROM pulse_jobs j WHERE j.slot=r.slot AND j.state IN ('wait','sending'))
                ORDER BY slot LIMIT 1""")
            if item:
                slot=item["slot"]
                try:
                    await self.tell(self.db.report(slot),[[button("Отчёты","reports")]])
                    self.db.q("UPDATE pulse_runs SET reported=1 WHERE slot=?",slot)
                except Failure as e:
                    logging.warning("Отчёт не доставлен, код %s",e.code)
                    await asyncio.sleep(max(30,e.retry))
            await asyncio.sleep(4)

    async def timer(self):
        while True:
            await asyncio.sleep(5)
            if self.clock:
                mid,expires=self.clock
                due=self.db.settings()["due"]
                text=self.timer_text(due)
                if now()>=expires or not due:
                    self.clock=None
                    text="Обновление приостановлено. Нажми «Обновить»." if due else text
                try:
                    await self.api("editMessageText",chat_id=self.owner,message_id=mid,text=text,
                                   reply_markup={"inline_keyboard":[[button("Обновить","clock")],BACK]})
                except Failure:
                    self.clock=None

    async def poll(self,started):
        offset=self.db.settings()['cursor_id']
        while True:
            try:
                updates=await self.api("getUpdates",offset=offset,timeout=22 if started.is_set() else 0,
                                       allowed_updates=["message","callback_query","my_chat_member"])
                self.polled=time.monotonic()
                for u in updates:
                    try:
                        await self.handle(u)
                    except Failure as e:
                        logging.warning("Telegram не принял действие, код %s",e.code)
                    except (ValueError,KeyError,TypeError,IndexError) as e:
                        logging.warning("Неизвестное обновление %s",type(e).__name__)
                    offset=u["update_id"]+1
                    self.db.q("UPDATE pulse_settings SET cursor_id=? WHERE id=1",offset)
                    self.polled=time.monotonic()
                if not started.is_set() and len(updates)<100:
                    started.set()
            except Failure as e:
                if e.code in (409,401):
                    raise RuntimeError("Проверь токен и число процессов") from None
                logging.warning("Нет связи с Telegram, код %s",e.code)
                await asyncio.sleep(max(3,e.retry))


async def main():
    token=os.getenv("BOT_TOKEN","").strip()
    owner=int(os.getenv("ADMIN_ID","0"))
    if not token or owner<=0:
        raise RuntimeError("Проверь BOT_TOKEN и ADMIN_ID")
    async with aiohttp.ClientSession() as http:
        api=Telegram(http,token)
        try:
            me=await api("getMe")
        except Failure as e:
            if e.code==401:
                raise RuntimeError("Неверный BOT_TOKEN") from None
            raise
        while True:
            try:
                db=DB(os.environ["DATABASE_URL"],me["id"],owner)
                break
            except BusyDB:
                logging.info("Второй экземпляр ждёт освобождения очереди")
                await asyncio.sleep(4)
        bot=Bot(db,api,owner,me)
        stop=asyncio.Event()
        started=asyncio.Event()
        async def health(_):
            ok=started.is_set() and time.monotonic()-bot.heartbeat<30 and time.monotonic()-bot.polled<90
            return web.json_response({"ok":ok},status=200 if ok else 503)
        server=web.Application()
        server.router.add_get("/health",health)
        runner=web.AppRunner(server,access_log=None)
        tasks=[]
        try:
            await runner.setup()
            await web.TCPSite(runner,"0.0.0.0",int(os.getenv("PORT","8080"))).start()
            if (await api("getWebhookInfo")).get("url"):
                raise RuntimeError("Используй отдельного бота без вебхука")
            loop=asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                with suppress(NotImplementedError):
                    loop.add_signal_handler(sig,stop.set)
            async def after_updates():
                await started.wait()
                logging.info("ПУЛЬС запущен. Часовой пояс Алматы.")
                await bot.scheduler()
            tasks=[asyncio.create_task(c) for c in (
                bot.poll(started),after_updates(),bot.reports(),bot.timer(),stop.wait())]
            done,_=await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            try:
                await runner.cleanup()
            finally:
                db.conn.close()
                for sig in (signal.SIGTERM, signal.SIGINT):
                    with suppress(NotImplementedError):
                        asyncio.get_running_loop().remove_signal_handler(sig)


async def supervise():
    delay=3
    while True:
        since=time.monotonic()
        try:
            await main()
            return
        except Exception as e:
            temporary=isinstance(e, Failure) or (
                type(e).__module__.startswith("psycopg") and
                any(c.__name__ in {"OperationalError","InterfaceError"} for c in type(e).__mro__))
            if not temporary:
                raise
            if time.monotonic()-since>120:
                delay=3
            wait=max(delay,getattr(e,"retry",0))
            logging.warning("Связь потеряна (%s). Новый запуск через %s с",type(e).__name__,wait)
            for sig in (signal.SIGTERM, signal.SIGINT):
                with suppress(NotImplementedError):
                    asyncio.get_running_loop().remove_signal_handler(sig)
            await asyncio.sleep(wait)
            delay=min(delay*2,45)


if __name__=="__main__":
    logging.basicConfig(level=logging.INFO,format="%(levelname)s %(message)s")
    try:
        asyncio.run(supervise())
    except RuntimeError as e:
        raise SystemExit(str(e)) from None
    except Exception as e:
        logging.error("Запуск прерван (%s). Проверь DATABASE_URL, ADMIN_ID, BOT_TOKEN и соединение.",type(e).__name__)
        raise SystemExit(1) from None
