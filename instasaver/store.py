import json
import secrets
import sqlite3
import time
from urllib.parse import urlsplit


def _url_host(url: str) -> str:
    h = (urlsplit(url or '').hostname or '').lower()
    for pfx in ('www.', 'm.', 'mobile.'):
        if h.startswith(pfx):
            h = h[len(pfx):]
    return {
        'twitter.com': 'x.com', 'fxtwitter.com': 'x.com', 'vxtwitter.com': 'x.com',
        'fixupx.com': 'x.com', 'ddinstagram.com': 'instagram.com', 'instagr.am': 'instagram.com',
        'youtu.be': 'youtube.com', 'vm.tiktok.com': 'tiktok.com', 'vt.tiktok.com': 'tiktok.com',
        'threads.net': 'threads.com',
    }.get(h, h or 'other')


class Store:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.row_factory=sqlite3.Row
        self.db.executescript('''
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT);
CREATE TABLE IF NOT EXISTS inbox(id INTEGER PRIMARY KEY,body TEXT NOT NULL,done INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY AUTOINCREMENT,update_id INTEGER,chat INTEGER,user INTEGER,message INTEGER,url TEXT,mode TEXT,state TEXT DEFAULT 'queued',status_message INTEGER,created REAL,UNIQUE(update_id,url));
CREATE TABLE IF NOT EXISTS settings(user INTEGER PRIMARY KEY,mode TEXT);
CREATE TABLE IF NOT EXISTS user_subs(user INTEGER PRIMARY KEY,enabled INTEGER DEFAULT 0,style TEXT DEFAULT 'dynamic');
CREATE TABLE IF NOT EXISTS sent(job INTEGER,item TEXT,kind TEXT,file_id TEXT,message INTEGER,PRIMARY KEY(job,item,kind));
CREATE TABLE IF NOT EXISTS cache(key TEXT,mode TEXT,user INTEGER,private INTEGER,payload TEXT,created REAL,PRIMARY KEY(key,mode,user));
CREATE TABLE IF NOT EXISTS tokens(token TEXT PRIMARY KEY,user INTEGER NOT NULL,chat INTEGER NOT NULL,created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS idx_tokens_user ON tokens(user);
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY,username TEXT,name TEXT,lang TEXT,source TEXT,referrer INTEGER,created_at REAL,last_seen REAL,downloads INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,ts REAL NOT NULL,user INTEGER NOT NULL,kind TEXT NOT NULL,source TEXT,meta TEXT);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
CREATE INDEX IF NOT EXISTS idx_events_user_kind ON events(user,kind);
''')
        if 'error' not in {r[1] for r in self.db.execute('PRAGMA table_info(jobs)')}:
            self.db.execute('ALTER TABLE jobs ADD COLUMN error TEXT')
        # Completed sends are checkpointed individually, so resume only remaining work.
        self.db.execute("UPDATE jobs SET state='queued' WHERE state='running'")
        self.db.execute("UPDATE jobs SET state='pending_subs' WHERE state='starting'")
        self._backfill_users()
        self.db.commit()

    def _backfill_users(self):
        """One-time idempotent backfill of users table from historical jobs & settings."""
        if self.db.execute("SELECT value FROM meta WHERE key='users_backfilled_v1'").fetchone():
            return
        now = time.time()
        self.db.execute('''
            INSERT OR IGNORE INTO users(id, source, created_at, last_seen, downloads)
            SELECT user, 'organic', COALESCE(MIN(created), ?), COALESCE(MAX(created), ?),
                   SUM(CASE WHEN state='done' THEN 1 ELSE 0 END)
            FROM jobs WHERE user IS NOT NULL GROUP BY user
        ''', (now, now))
        self.db.execute('''
            INSERT OR IGNORE INTO users(id, source, created_at, last_seen, downloads)
            SELECT user, 'legacy', 0, 0, 0 FROM settings WHERE user IS NOT NULL
        ''')
        self.db.execute("INSERT OR REPLACE INTO meta VALUES('users_backfilled_v1','1')")

    def execute(self,sql,args=()):
        cur=self.db.execute(sql,args);self.db.commit();return cur

    def offset(self):
        r=self.db.execute("SELECT value FROM meta WHERE key='offset'").fetchone()
        return int(r[0]) if r else 0

    def ingest(self,updates):
        with self.db:
            for u in updates:
                self.db.execute('INSERT OR IGNORE INTO inbox(id,body) VALUES(?,?)',(u['update_id'],json.dumps(u)))
            if updates:
                self.db.execute("INSERT OR REPLACE INTO meta VALUES('offset',?)",(str(max(u['update_id'] for u in updates)+1),))

    def pending(self):
        return self.db.execute('SELECT * FROM inbox WHERE done=0 ORDER BY id LIMIT 20').fetchall()

    def mode(self,user):
        r=self.db.execute('SELECT mode FROM settings WHERE user=?',(user,)).fetchone()
        return r[0] if r else 'video'

    def subs_config(self,user):
        r=self.db.execute('SELECT enabled,style FROM user_subs WHERE user=?',(user,)).fetchone()
        if not r:
            return False,'dynamic'
        return bool(r[0]),(r[1] or 'dynamic')

    def set_subs_enabled(self,user,enabled):
        _,style=self.subs_config(user)
        self.execute('INSERT OR REPLACE INTO user_subs(user,enabled,style) VALUES(?,?,?)',(user,int(bool(enabled)),style))

    def set_subs_style(self,user,style):
        enabled,_=self.subs_config(user)
        self.execute('INSERT OR REPLACE INTO user_subs(user,enabled,style) VALUES(?,?,?)',(user,int(enabled),style))

    def add(self,u,m,url,mode=None):
        self.execute('INSERT OR IGNORE INTO jobs(update_id,chat,user,message,url,mode,created) VALUES(?,?,?,?,?,?,?)',
            (u,m['chat']['id'],m['from']['id'],m['message_id'],url,mode or self.mode(m['from']['id']),time.time()))
        return self.db.execute('SELECT * FROM jobs WHERE update_id=? AND url=?',(u,url)).fetchone()

    CACHE_TTL=7*86400

    def cached(self,key,mode,user):
        """Telegram file_ids of an earlier delivery. Private (cookie) results only for their owner."""
        r=self.db.execute('SELECT payload FROM cache WHERE key=? AND mode=? AND created>? AND (private=0 OR user=?) ORDER BY private,created DESC LIMIT 1',
            (key,mode,time.time()-self.CACHE_TTL,user)).fetchone()
        return json.loads(r[0]) if r else None

    def remember(self,key,mode,user,private,payload):
        self.execute('INSERT OR REPLACE INTO cache VALUES(?,?,?,?,?,?)',(key,mode,user,int(private),json.dumps(payload),time.time()))
        self.execute('DELETE FROM cache WHERE created<?',(time.time()-self.CACHE_TTL,))

    def forget(self,key,mode):
        self.execute('DELETE FROM cache WHERE key=? AND mode=?',(key,mode))

    def get_or_create_token(self,user,chat):
        row=self.db.execute('SELECT token,chat FROM tokens WHERE user=? ORDER BY created DESC LIMIT 1',(user,)).fetchone()
        if row:
            if row['chat']!=chat:
                self.execute('UPDATE tokens SET chat=? WHERE token=?',(chat,row['token']))
            return row['token']
        return self.reset_token(user,chat)

    def reset_token(self,user,chat):
        tok=secrets.token_urlsafe(24)
        with self.db:
            self.db.execute('DELETE FROM tokens WHERE user=?',(user,))
            self.db.execute('INSERT INTO tokens(token,user,chat,created) VALUES(?,?,?,?)',(tok,user,chat,time.time()))
        return tok

    def resolve_token(self,token):
        if not token or not isinstance(token,str) or len(token)>128:
            return None
        row=self.db.execute('SELECT user,chat FROM tokens WHERE token=?',(token,)).fetchone()
        return {'user':row['user'],'chat':row['chat']} if row else None

    # ------------------------------------------------------------ kv / users / analytics
    def kv_get(self,key):
        r=self.db.execute('SELECT value FROM meta WHERE key=?',(key,)).fetchone()
        return r[0] if r else None

    def kv_set(self,key,value):
        self.execute('INSERT OR REPLACE INTO meta VALUES(?,?)',(key,str(value)))

    def ensure_user(self,uid,*,username=None,name=None,lang=None,source=None,referrer=None):
        now=time.time()
        row=self.db.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone()
        if row is None:
            self.execute(
                'INSERT INTO users(id,username,name,lang,source,referrer,created_at,last_seen,downloads) VALUES(?,?,?,?,?,?,?,?,0)',
                (uid,username,name,lang,source or 'organic',referrer,now,now),
            )
            return dict(self.db.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone()),True
        self.execute(
            'UPDATE users SET username=COALESCE(?,username), name=COALESCE(?,name), lang=COALESCE(?,lang), last_seen=? WHERE id=?',
            (username,name,lang,now,uid),
        )
        return dict(self.db.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone()),False

    def get_user(self,uid):
        r=self.db.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone()
        return dict(r) if r else None

    def record_event(self,uid,kind,source=None,**meta):
        self.execute(
            'INSERT INTO events(ts,user,kind,source,meta) VALUES(?,?,?,?,?)',
            (time.time(),uid,kind,source,json.dumps(meta,ensure_ascii=False) if meta else None),
        )

    def touch_download(self,uid,*,site=None,mode=None,cached=False,took=None,via='tg'):
        now=time.time()
        with self.db:
            self.db.execute(
                'INSERT OR IGNORE INTO users(id,source,created_at,last_seen,downloads) VALUES(?,?,?,?,0)',
                (uid,'organic',now,now),
            )
            self.db.execute('UPDATE users SET downloads=downloads+1, last_seen=? WHERE id=?',(now,uid))
            meta={'site':site,'mode':mode,'cached':bool(cached),'took':round(took,3) if isinstance(took,(int,float)) else None,'via':via}
            self.db.execute('INSERT INTO events(ts,user,kind,source,meta) VALUES(?,?,?,?,?)',(now,uid,'download',None,json.dumps(meta,ensure_ascii=False)))
        return dict(self.db.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone())

    def totals(self):
        u=self.db.execute('SELECT count(*) FROM users').fetchone()[0]
        d=self.db.execute("SELECT count(*) FROM jobs WHERE state='done'").fetchone()[0]
        return {'users':u,'downloads':d}

    def downloads_in_window(self,start_ts,end_ts):
        return self.db.execute("SELECT count(*) FROM jobs WHERE state='done' AND created>=? AND created<?",(start_ts,end_ts)).fetchone()[0]

    def stats(self):
        now=time.time()
        d1=now-86400
        d7=now-7*86400
        users=self.db.execute('SELECT count(*) FROM users').fetchone()[0]
        users_24h=self.db.execute('SELECT count(*) FROM users WHERE created_at>=?',(d1,)).fetchone()[0]
        activated=self.db.execute('SELECT count(*) FROM users WHERE downloads>0').fetchone()[0]
        active_7d=self.db.execute('SELECT count(*) FROM users WHERE last_seen>=?',(d7,)).fetchone()[0]
        referred=self.db.execute('SELECT count(*) FROM users WHERE referrer IS NOT NULL').fetchone()[0]
        downloads=self.db.execute("SELECT count(*) FROM jobs WHERE state='done'").fetchone()[0]
        downloads_24h=self.db.execute("SELECT count(*) FROM jobs WHERE state='done' AND created>=?",(d1,)).fetchone()[0]
        failed_24h=self.db.execute("SELECT count(*) FROM jobs WHERE state='failed' AND created>=?",(d1,)).fetchone()[0]
        modes=self.db.execute("SELECT mode, count(*) c FROM jobs WHERE state='done' AND created>=? GROUP BY mode ORDER BY c DESC",(d7,)).fetchall()
        url_rows=self.db.execute("SELECT url FROM jobs WHERE state='done' AND created>=?",(d7,)).fetchall()
        site_counts={}
        for r in url_rows:
            h=_url_host(r[0])
            site_counts[h]=site_counts.get(h,0)+1
        top_sites=sorted(site_counts.items(),key=lambda kv:-kv[1])[:6]
        quick_tokens=self.db.execute('SELECT count(DISTINCT user) FROM tokens').fetchone()[0]
        return {
            'users':users,'users_24h':users_24h,'activated':activated,'active_7d':active_7d,
            'referred':referred,'downloads':downloads,'downloads_24h':downloads_24h,'failed_24h':failed_24h,
            'modes':[(r[0] or 'video',r[1]) for r in modes],'sites':top_sites,'quick_users':quick_tokens,
        }

    def timings(self,hours=24):
        since=time.time()-hours*3600
        rows=self.db.execute("SELECT meta FROM events WHERE kind='download' AND ts>=?",(since,)).fetchall()
        out=[]
        for r in rows:
            if not r[0]:
                continue
            try:
                m=json.loads(r[0])
                if not m.get('cached') and isinstance(m.get('took'),(int,float)):
                    out.append(float(m['took']))
            except Exception:
                pass
        return out

    def funnel(self,days=7):
        since=time.time()-days*86400
        r=self.db.execute('''
            SELECT count(*) AS started,
                   SUM(CASE WHEN downloads>=1 THEN 1 ELSE 0 END) AS first,
                   SUM(CASE WHEN downloads>=2 THEN 1 ELSE 0 END) AS second,
                   SUM(CASE WHEN downloads>=5 THEN 1 ELSE 0 END) AS five,
                   SUM(CASE WHEN referrer IS NOT NULL THEN 1 ELSE 0 END) AS referred
            FROM users WHERE created_at>=?
        ''',(since,)).fetchone()
        return {k:int(r[k] or 0) for k in ('started','first','second','five','referred')}

    def source_counts(self,days=30):
        since=time.time()-days*86400
        rows=self.db.execute('''
            SELECT COALESCE(NULLIF(source,''),'organic') AS s, count(*) AS n,
                   SUM(CASE WHEN downloads>0 THEN 1 ELSE 0 END) AS act
            FROM users WHERE created_at>=? GROUP BY s ORDER BY n DESC LIMIT 12
        ''',(since,)).fetchall()
        return [(r[0],int(r[1]),int(r[2] or 0)) for r in rows]

    def source_window(self,start_ts,end_ts):
        new_rows=self.db.execute('''
            SELECT COALESCE(NULLIF(source,''),'organic') AS s, count(*) AS n,
                   SUM(CASE WHEN downloads>0 THEN 1 ELSE 0 END) AS act
            FROM users WHERE created_at>=? AND created_at<? GROUP BY s
        ''',(start_ts,end_ts)).fetchall()
        ret_rows=self.db.execute('''
            SELECT COALESCE(NULLIF(source,''),'organic') AS s, count(*) AS b
            FROM events WHERE kind='entry' AND ts>=? AND ts<? GROUP BY s
        ''',(start_ts,end_ts)).fetchall()
        by={}
        for s,n,act in new_rows:
            by[s]=[int(n),int(act or 0),0]
        for s,b in ret_rows:
            by.setdefault(s,[0,0,0])[2]=int(b)
        return sorted([(s,v[0],v[1],v[2]) for s,v in by.items()],key=lambda x:-(x[1]+x[3]))

    def source_window_new(self,start_ts,end_ts):
        rows=self.db.execute('''
            SELECT COALESCE(NULLIF(source,''),'organic') AS s, count(*) AS n,
                   SUM(CASE WHEN downloads>0 THEN 1 ELSE 0 END) AS act
            FROM users WHERE created_at>=? AND created_at<? GROUP BY s ORDER BY n DESC
        ''',(start_ts,end_ts)).fetchall()
        return [(r[0],int(r[1]),int(r[2] or 0)) for r in rows]
