"""Тесты без реального токена и без внешних отправок."""
import asyncio
from datetime import datetime
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from bot import DB,Bot,parse,Failure,ZONE,now,next_slot,countdown,PERIOD,GRACE,emoji_ids


ME=dict(id=77,username="test_bot")
OWNER=111
CHAT=-10012345678
TIME=int(datetime(2026,12,31,23,59,59,tzinfo=ZONE).timestamp())
SLOT=TIME+1
POSTS=[
    {"text":"Привет!", "entities":[{"type":"bold","offset":0,"length":6}]},
    {"photo":[{"file_id":"tiny"},{"file_id":"big"}],"caption":"Фото"},
    {"video":{"file_id":"v"},"caption":"🔥","caption_entities":[{"offset":0,"length":2,
        "type":"custom_emoji","custom_emoji_id":"1234"}]},
    {"animation":{"file_id":"gif"},"document":{"file_id":"gif"}}
]


def msg(text="",uid=OWNER,cid=OWNER,**extra):
    return {"message":{"from":{"id":uid},"chat":{"type":"private" if cid==uid else "supergroup",
        "id":cid,"title":"Чат"},"text":text,"message_id":7,**extra}}


def cb(key,uid=OWNER):
    return {"callback_query":{"from":{"id":uid},"id":"callback","data":key,
             "message":msg(uid=uid,cid=uid)["message"]}}


class Fake:
    def __init__(self):
        self.calls=[]
        self.errors=[]
        self.hook=None
        self.strip=False

    async def __call__(self,method,**kwargs):
        self.calls.append((method,kwargs))
        if method=="getChatAdministrators":
            return [{"status":"administrator","user":{"id":123}}]
        if kwargs.get("chat_id")==CHAT:
            if self.hook: self.hook()
            if self.errors: raise self.errors.pop(0)
        if self.strip:
            kwargs.pop("caption_entities",None)
        return dict(kwargs,message_id=len(self.calls))

    def group(self,cid=CHAT):
        return [(m,k) for m,k in self.calls if k.get("chat_id")==cid]


class Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.gap=patch("bot.GAP",0)
        self.gap.start()
        self.addCleanup(self.gap.stop)
        self.clock=patch("bot.now",return_value=SLOT)
        self.time=self.clock.start()
        self.addCleanup(self.clock.stop)
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path="sqlite:///"+str(Path(self.tmp.name)/"tests.db")
        self.api=Fake()
        self.open()

    def open(self):
        self.db=DB(self.path,77,OWNER)
        self.bot=Bot(self.db,self.api,OWNER,ME)
        self.addCleanup(self.db.conn.close)

    def setup_run(self,rooms=1):
        for n,p in enumerate(POSTS,1):
            self.db.save(n,parse(p))
        for i in range(rooms):
            self.db.consent(CHAT-i,str(i),True)
            self.db.select(CHAT-i,True)
        self.assertTrue(self.db.start(TIME))

    def states(self,slot=SLOT):
        return [x["state"] for x in self.db.all("SELECT state FROM pulse_jobs WHERE slot=? ORDER BY n",slot)]

    def test_midnight(self):
        self.assertEqual(next_slot(TIME),SLOT)
        self.assertEqual(next_slot(SLOT),SLOT+7200)
        self.assertEqual(countdown(7200),"02:00:00")
        self.assertEqual(datetime.fromtimestamp(SLOT,ZONE).year,2027)

    def test_formats(self):
        parsed=[parse(p) for p in POSTS]
        self.assertEqual([p["method"] for p in parsed],["sendMessage","sendPhoto","sendVideo","sendAnimation"])
        self.assertEqual(parsed[1]['params']['photo'],'big')
        self.assertEqual(emoji_ids(parsed[2]['params']),[(0,'1234')])
        self.assertEqual(parsed[0]['params']['entities'],POSTS[0]['entities'])
        for p in ({"media_group_id":"x","photo":[{}]}, {"text":"1","has_protected_content":True}, {}):
            with self.assertRaises(ValueError):
                parse(p)

    async def test_only_owner(self):
        await self.bot.handle(msg("/start",123,123))
        self.assertFalse(self.api.calls)
        await self.bot.handle(cb("edit:1",123))
        self.assertIsNone(self.bot.form)
        await self.bot.handle(msg("/enable",uid=333,cid=CHAT))
        self.assertFalse(self.db.rooms())

    async def test_consent(self):
        await self.bot.handle(msg("/enable@test_bot",uid=123,cid=CHAT))
        self.assertTrue(self.db.room(CHAT)["consent"])
        self.assertFalse(self.db.active())
        await self.bot.handle(cb(f"pick:{CHAT}:1:0"))
        self.assertTrue(self.db.active())
        await self.bot.handle(msg("/disable",uid=123,cid=CHAT))
        await self.bot.handle(cb(f"pick:{CHAT}:1:0"))
        self.assertFalse(self.db.active())
        await self.bot.handle(msg("/enable",uid=123,cid=CHAT))
        self.assertFalse(self.db.active())

    async def test_upload(self):
        await self.bot.handle(cb("edit:3"))
        await self.bot.handle(msg(**POSTS[2]))
        self.assertNotIn("3",self.db.posts())
        key="save:"+self.bot.form[2]
        await self.bot.handle(cb(key))
        await self.bot.handle(cb(key))
        self.assertEqual(self.db.posts(),{"3":parse(POSTS[2])})
        self.api.strip=True
        await self.bot.handle(cb("edit:2"))
        await self.bot.handle(msg(**POSTS[2]))
        self.assertEqual(self.bot.form[0],"input")
        self.assertIn("Premium",self.api.calls[-1][1]["text"])

    async def test_preview(self):
        self.setup_run()
        await self.bot.handle(msg("/preview"))
        self.assertEqual([m for m,k in self.api.calls][:4],["sendMessage","sendPhoto","sendVideo","sendAnimation"])
        self.assertFalse(self.api.group())

    async def test_start_confirm(self):
        self.assertFalse(self.db.start(TIME))
        self.setup_run()
        self.db.pause()
        await self.bot.handle(msg("/run"))
        nonce=self.bot.form[2]
        self.db.select(CHAT,False)
        await self.bot.handle(cb("go:"+nonce))
        self.assertFalse(self.db.settings()["due"])
        self.db.select(CHAT,True)
        await self.bot.handle(msg("/run"))
        await self.bot.handle(cb("go:"+self.bot.form[2]))
        self.assertEqual(self.db.settings()["due"],SLOT+PERIOD)
        await self.bot.handle(msg("/timer"))
        self.assertIn("02:00:00",self.api.calls[-1][1]["text"])

    async def test_whole_day(self):
        self.setup_run(5)
        for i in range(12):
            t=SLOT+i*PERIOD
            self.time.return_value=t
            self.db.tick(t)
            self.db.tick(t)
            await asyncio.gather(*(self.bot.deliver(t,CHAT-j) for j in range(5)))
            self.assertEqual(self.states(t),["sent"]*20)
            await self.bot.deliver(t,CHAT)
        for i in range(5): self.assertEqual(len(self.api.group(CHAT-i)),48)
        self.assertEqual(self.db.settings()["due"],SLOT+86400)

    async def test_recovery(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.db.q("UPDATE pulse_jobs SET state='sent' WHERE n=1")
        self.db.q("UPDATE pulse_jobs SET state='sending' WHERE n=2")
        self.db.conn.close()
        self.open()
        self.db.tick(SLOT+20)
        await self.bot.deliver(SLOT,CHAT)
        self.assertEqual(self.states(),["sent","unknown","sent","sent"])
        self.assertEqual(len(self.api.group()),2)
        self.assertIn("Нет подтверждения",self.db.report(SLOT))

    async def test_late(self):
        self.setup_run()
        self.db.tick(SLOT+GRACE)
        self.assertFalse(self.states())
        self.assertIn("истекло",self.db.report(SLOT))
        t=SLOT+PERIOD*4+8
        self.time.return_value=t
        self.db.tick(t)
        self.assertIn("Пропущено",self.db.report(SLOT+PERIOD))
        await self.bot.deliver(t-8,CHAT)
        self.assertEqual(len(self.api.group()),4)

    async def test_order_and_change(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.db.save(1,parse({"text":"NEW"}))
        await self.bot.deliver(SLOT,CHAT)
        self.assertEqual(self.api.group()[0][1]["text"],"Привет!")
        self.time.return_value=SLOT+PERIOD
        self.db.tick(SLOT+PERIOD)
        await self.bot.deliver(SLOT+PERIOD,CHAT)
        self.assertEqual(self.api.group()[4][1]["text"],"NEW")

    async def test_ambiguous_and_forbidden(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.errors=[Failure(0),Failure(403)]
        await self.bot.deliver(SLOT,CHAT)
        self.assertEqual(self.states(),["unknown","fail","skip","skip"])
        self.assertFalse(self.db.active())

    async def test_midbatch_consent(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.hook=lambda:self.db.consent(CHAT,"",False)
        await self.bot.deliver(SLOT,CHAT)
        self.assertEqual(self.states(),["sent","skip","skip","skip"])

    async def test_pause(self):
        self.setup_run()
        self.db.tick(SLOT)
        await self.bot.handle(msg("/pause"))
        self.db.tick(SLOT+PERIOD)
        self.assertFalse(self.db.settings()["due"])
        self.assertEqual(self.states(),["skip"]*4)
        self.assertEqual(self.states(SLOT+PERIOD),[])

    async def test_rate_limit(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.errors=[Failure(429,5)]
        async def fakewait(seconds):
            self.time.return_value+=seconds
        with patch("bot.asyncio.sleep",new=fakewait):
            await self.bot.deliver(SLOT,CHAT)
        self.assertEqual(self.states(),["sent"]*4)
        self.assertGreaterEqual(self.time.return_value,SLOT+5)

    async def test_scheduler(self):
        self.setup_run(3)
        task=asyncio.create_task(self.bot.scheduler())
        for _ in range(20):
            await asyncio.sleep(0)
            if self.states()==["sent"]*12:
                break
        task.cancel()
        await asyncio.gather(task,return_exceptions=True)
        self.assertEqual(self.states(),["sent"]*12)

    async def test_binding(self):
        with self.assertRaises(RuntimeError):
            DB(self.path,ME["id"],222)

    async def test_reconnect(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.errors=[Failure(-1,8)]
        async def fakewait(seconds):
            self.time.return_value+=seconds
        with patch("bot.asyncio.sleep",new=fakewait):
            await self.bot.deliver(SLOT,CHAT)
        self.assertEqual(self.states(),["sent"]*4)
        self.assertGreaterEqual(self.time.return_value,SLOT+8)

    async def test_bot_removed(self):
        self.setup_run()
        await self.bot.handle({"my_chat_member":{"chat":{"id":CHAT},"new_chat_member":{"status":"kicked"}}})
        self.assertFalse(self.db.active())
        self.assertFalse(self.db.room(CHAT)["consent"])

    async def test_redeploy(self):
        self.setup_run(5)
        self.db.conn.close()
        self.open()
        self.assertEqual(len(self.db.active()),5)
        self.assertEqual(self.db.posts()["2"],parse(POSTS[1]))
        self.assertEqual(self.db.settings()["due"],SLOT)
        self.db.tick(SLOT)
        self.assertEqual(self.states(),["wait"]*20)
