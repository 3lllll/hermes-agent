"""v7 resident queue lifecycle tests; no network calls."""
import asyncio, json, os, sqlite3, tempfile, time
from pathlib import Path
from gateway.outbound_queue import OutboundConfig, OutboundScheduler, OutboundStore, classify_send_error
from gateway.platforms.weixin import send_weixin_direct

SCHEMA = """
CREATE TABLE hermes_schema_migrations (version INTEGER PRIMARY KEY,name TEXT NOT NULL,applied_at INTEGER NOT NULL); INSERT INTO hermes_schema_migrations VALUES(7,'minimal single-writer',1);
CREATE TABLE outbound_messages (message_id TEXT PRIMARY KEY,conversation_id TEXT NOT NULL,message_type TEXT NOT NULL,source TEXT NOT NULL,priority INTEGER NOT NULL,payload_json TEXT NOT NULL,depends_on_message_id TEXT,status TEXT NOT NULL,not_before INTEGER NOT NULL,expires_at INTEGER,defer_reason TEXT,attempt_count INTEGER NOT NULL DEFAULT 0,required_context_generation INTEGER,claimed_by TEXT,claimed_at INTEGER,lease_expires_at INTEGER,sent_at INTEGER,delivery_unknown_at INTEGER,last_error_code TEXT,last_error_message TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE TABLE conversation_send_state (conversation_id TEXT PRIMARY KEY,latest_context_token TEXT,context_generation INTEGER NOT NULL DEFAULT 0,last_user_activity_at INTEGER,last_sent_at INTEGER,next_allowed_at INTEGER,lease_owner TEXT,lease_expires_at INTEGER,in_flight_message_id TEXT,updated_at INTEGER NOT NULL);
"""
class Result:
    def __init__(self, success=True, error=None): self.success, self.error = success, error
class Adapter:
    def __init__(self): self._outbound_store=None; self.calls=[]; self.metadata=[]; self.failure=None; self.gate=asyncio.Lock()
    async def send(self, chat, text, metadata=None):
        async with self.gate: self.calls.append(self._outbound_store.context_token_for_attempt(chat, metadata['_outbound_message_id'])); self.metadata.append(metadata); return Result(not self.failure, self.failure)
    async def send_image_file(self, chat, image, metadata=None): return await self.send(chat, image, metadata)
def config(path):
    os.environ.update({'HERMES_OUTBOUND_SCHEDULER_ENABLED':'true','HERMES_OUTBOUND_DB_PATH':str(path),'HERMES_OUTBOUND_WORKERS':'1','ILINK_SEND_COOLDOWN_MS':'1000','HERMES_REPORT_IDLE_WINDOW_MS':'0','HERMES_OUTBOUND_LEASE_MS':'1000','HERMES_OUTBOUND_POLL_MS':'100'})
    return OutboundConfig.from_env()
def add(path, ident='m', status='queued', depends=None, source='scheduled_report'):
    now=int(time.time()*1000); db=sqlite3.connect(path); db.execute("INSERT INTO outbound_messages(message_id,conversation_id,message_type,source,priority,payload_json,depends_on_message_id,status,not_before,expires_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",(ident,'test','text',source,20,json.dumps({'kind':'text','text':'hello'}),depends,status,now-1,now+100000,now,now)); db.commit(); db.close()
def seeded():
    d=tempfile.TemporaryDirectory(); p=Path(d.name)/'q.db'; db=sqlite3.connect(p); db.executescript(SCHEMA); db.close(); return d,p
def test_same_token_does_not_increment_generation():
    d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','same'); store.context.record_inbound('test','same'); assert store.context.snapshot('test').generation==1; d.cleanup()
def test_new_token_increments_generation():
    d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','one'); store.context.record_inbound('test','two'); assert store.context.snapshot('test').generation==2; d.cleanup()
def test_direct_weixin_send_is_permanently_rejected(monkeypatch):
    monkeypatch.setenv('HERMES_DIRECT_SEND_ENABLED','true'); result=asyncio.run(send_weixin_direct(extra={},token='x',chat_id='test',message='x')); assert result['error_category']=='direct_send_disabled'
def test_invalid_token_waits_for_genuinely_new_context():
    async def run():
        d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','old'); add(p); a=Adapter(); a._outbound_store=store; a.failure='iLink sendmessage error: ret=-2 errmsg=prepare failed'; s=OutboundScheduler(a,store.config); await s._process(store.candidate()); db=sqlite3.connect(p); assert db.execute("SELECT status,required_context_generation FROM outbound_messages").fetchone()==('waiting_for_context',2); db.close(); assert store.candidate() is None; store.context.record_inbound('test','old'); assert store.candidate() is None; store.context.record_inbound('test','new'); assert store.candidate() is not None; d.cleanup()
    asyncio.run(run())
def test_timeout_is_delivery_unknown_and_not_a_candidate():
    async def run():
        d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','t'); add(p); a=Adapter(); a._outbound_store=store; a.failure='timed out'; s=OutboundScheduler(a,store.config); await s._process(store.candidate()); assert store.candidate() is None; db=sqlite3.connect(p); assert db.execute('SELECT status FROM outbound_messages').fetchone()[0]=='delivery_unknown'; db.close(); d.cleanup()
    asyncio.run(run())
def test_token_is_read_after_adapter_gate_wait():
    async def run():
        d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','old'); add(p); a=Adapter(); a._outbound_store=store; await a.gate.acquire(); s=OutboundScheduler(a,store.config); task=asyncio.create_task(s._process(store.candidate())); await asyncio.sleep(0); store.context.record_inbound('test','new'); a.gate.release(); await task; assert a.calls==['new']; d.cleanup()
    asyncio.run(run())
def test_scheduler_marks_only_scheduled_reports_for_adapter_pacing():
    async def run():
        d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','t'); add(p,'report'); a=Adapter(); a._outbound_store=store; s=OutboundScheduler(a,store.config); await s._process(store.candidate()); assert a.metadata[-1]['_outbound_automatic'] is True; add(p,'chat',source='chat_reply'); await s._process(store.candidate()); assert a.metadata[-1]['_outbound_automatic'] is False; add(p,'alert',source='critical_alert'); await s._process(store.candidate()); assert a.metadata[-1]['_outbound_automatic'] is False; d.cleanup()
    asyncio.run(run())
def test_post_send_commit_failure_becomes_delivery_unknown_without_failure_transition():
    async def run():
        d,p=seeded(); store=OutboundStore(config(p)); store.context.record_inbound('test','t'); add(p); a=Adapter(); a._outbound_store=store; s=OutboundScheduler(a,store.config); failures=[]
        def fail_success(message): raise sqlite3.OperationalError('database is locked')
        original_failure=store.failure
        def record_failure(*args): failures.append(args); return original_failure(*args)
        store.success=fail_success; store.failure=record_failure
        await s._process(store.candidate())
        db=sqlite3.connect(p); assert db.execute("SELECT status,last_error_code FROM outbound_messages").fetchone()==('delivery_unknown','post_send_persistence_failed'); db.close(); assert failures==[]; d.cleanup()
    asyncio.run(run())
def test_media_waits_for_text_and_dependency_failure_is_failed():
    d,p=seeded(); store=OutboundStore(config(p)); add(p,'text'); add(p,'image',depends='text'); assert store.dependency_state(store.candidate())[0]=='ready'; db=sqlite3.connect(p); db.execute("UPDATE outbound_messages SET status='failed' WHERE message_id='text'"); db.commit(); db.close(); msg=store.candidate(); assert store.dependency_state(msg)[0]=='terminal_failure'; store.mark_failed(msg,'dependency_failed'); db=sqlite3.connect(p); assert db.execute("SELECT status FROM outbound_messages WHERE message_id='image'").fetchone()[0]=='failed'; db.close(); d.cleanup()
def test_classifier_is_strict_for_prepare_failed():
    assert classify_send_error(RuntimeError('prepare failed')) == 'unknown_error'; assert classify_send_error(RuntimeError('ret=-2 errmsg=prepare failed')) == 'invalid_context_token'; assert classify_send_error(RuntimeError('connection reset')) == 'network_error'
def test_fifth_backoff_is_900_seconds_and_unknown_error_fails():
    d,p=seeded(); store=OutboundStore(config(p)); add(p); message={'message_id':'m','attempt_count':4}; before=int(time.time()*1000); assert store.failure(message,'network_error','connection reset')=='retry_wait'; db=sqlite3.connect(p); retry_at=db.execute("SELECT not_before FROM outbound_messages WHERE message_id='m'").fetchone()[0]; assert 899_000 <= retry_at-before <= 901_000; db.close(); message['attempt_count']=5; assert store.failure(message,'network_error','connection reset')=='failed'; message['attempt_count']=0; assert store.failure(message,'unknown_error','unexpected')=='failed'; d.cleanup()
