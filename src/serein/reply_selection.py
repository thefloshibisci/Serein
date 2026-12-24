"""A logical question has one selected reply, independent of delivery retries."""
import json
import time

from .core.store import Store, encode


def initialize(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS superseded_replies (
        raw_id INTEGER PRIMARY KEY REFERENCES raw_events(id) ON DELETE CASCADE)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS reply_turns (
        window_id TEXT, turn_id TEXT, reply_id TEXT NOT NULL, issued INTEGER DEFAULT 0,
        feature_round INTEGER, persona_round INTEGER, upload_round INTEGER,
        PRIMARY KEY(window_id,turn_id))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS reply_versions (
        window_id TEXT, turn_id TEXT, reply_id TEXT, raw_id INTEGER REFERENCES raw_events(id) ON DELETE CASCADE,
        signal TEXT, PRIMARY KEY(window_id,turn_id,reply_id))""")
    conn.execute("CREATE INDEX IF NOT EXISTS reply_by_message ON reply_versions(window_id,reply_id)")
    conn.execute("""CREATE TABLE IF NOT EXISTS reply_effects (
        id INTEGER PRIMARY KEY, window_id TEXT, turn_id TEXT, reply_id TEXT,
        profile TEXT, session TEXT, effect TEXT, active INTEGER NOT NULL,
        UNIQUE(window_id,turn_id,reply_id))""")


def current(conn, window, turn):
    if turn:
        return conn.execute("SELECT * FROM reply_turns WHERE window_id=? AND turn_id=?", (window,turn)).fetchone()


def selected(conn, branch):
    return not branch or bool(conn.execute(
        "SELECT 1 FROM reply_turns WHERE window_id=? AND turn_id=? AND reply_id=?", branch).fetchone())


def _signal(conn, window, old, new, number):
    if not number:
        return
    name = 'anti_retreat:' + window
    row = conn.execute('SELECT value_json FROM background_state WHERE name=?', (name,)).fetchone()
    if not row:
        return
    saved = json.loads(row[0])
    if saved.get('checked_round') != number:
        return
    pending = saved.get('pending', {})
    if pending:
        conn.execute("UPDATE reply_versions SET signal=? WHERE window_id=? AND turn_id=? AND reply_id=?",
                     (encode(pending), *old))
    cached = conn.execute("SELECT signal FROM reply_versions WHERE window_id=? AND turn_id=? AND reply_id=?", new).fetchone()[0]
    restored = json.loads(cached) if cached else {}
    saved.update(token='', running_until=0, pending=restored, checked_round=number if restored else number-1)
    conn.execute("UPDATE background_state SET value_json=? WHERE name=?", (encode(saved), name))


def choose(conn, window, turn, reply, *, issued=0, raw_id=None, explicit=False):
    """Commit a completed reply or a choice echoed by the next question, never a partial stream."""
    key = (window,turn,reply)
    prior = current(conn, window, turn)
    conn.execute("""INSERT INTO reply_versions(window_id,turn_id,reply_id,raw_id) VALUES (?,?,?,?)
        ON CONFLICT(window_id,turn_id,reply_id) DO UPDATE SET raw_id=excluded.raw_id
        WHERE excluded.raw_id IS NOT NULL""", (*key,raw_id))
    if prior and prior['reply_id'] != reply:
        # A delayed upload or ACK cannot replace a newer, confirmed client selection.
        stale = issued < prior['issued']
        if raw_id and not issued and window.startswith('orangechat:'):
            # Upload workers can deliver a completed message before its Hook ACK,
            # or the user can have uploads enabled without any Hook evaluation.
            order = conn.execute("""SELECT julianday(n.created_at)-julianday(o.created_at)
                FROM reply_versions v JOIN raw_events o ON o.id=v.raw_id JOIN raw_events n ON n.id=?
                WHERE v.window_id=? AND v.turn_id=? AND v.reply_id=?""",
                (raw_id,window,turn,prior['reply_id'])).fetchone()
            if order and order[0]:
                stale = order[0] < 0
        if not explicit and stale:
            if raw_id:
                conn.execute('INSERT OR IGNORE INTO superseded_replies VALUES (?)', (raw_id,))
            return False
        old = (window,turn,prior['reply_id'])
        conn.execute("""INSERT OR IGNORE INTO superseded_replies SELECT raw_id FROM reply_versions
            WHERE window_id=? AND turn_id=? AND reply_id=? AND raw_id IS NOT NULL""", old)
        _signal(conn, window, old, key, prior['feature_round'])
        switch_effect(conn, key)
    conn.execute("""INSERT INTO reply_turns(window_id,turn_id,reply_id,issued) VALUES (?,?,?,?)
        ON CONFLICT(window_id,turn_id) DO UPDATE SET reply_id=excluded.reply_id,
        issued=max(issued,excluded.issued)""", (*key,issued))
    if prior and prior['reply_id'] != reply:
        conn.execute("""DELETE FROM superseded_replies WHERE raw_id IN
            (SELECT raw_id FROM reply_versions WHERE window_id=? AND turn_id=? AND reply_id=?)""",key)
    return True


def _previous_turn(conn, window, reply, turn):
    if not reply:
        return
    rows = conn.execute("""SELECT v.turn_id FROM reply_versions v JOIN reply_turns t USING(window_id,turn_id)
        WHERE v.window_id=? AND v.reply_id=? AND t.reply_id<>v.reply_id AND (?='' OR v.turn_id=?)""",
        (window,reply,turn,turn)).fetchall()
    if len(rows) == 1:
        return rows[0][0]


def select_previous(conn, window, reply, turn=''):
    prior = _previous_turn(conn,window,reply,turn)
    if prior:
        choose(conn,window,prior,reply,explicit=True,issued=time.time_ns())


def previous(database, window, reply, turn=''):
    if not isinstance(reply,str) or not reply:
        return
    with Store(database, read_only=True) as store:
        prior = _previous_turn(store.conn,window,reply,turn)
    if prior:
        with Store(database) as store, store.transaction(immediate=True):
            select_previous(store.conn,window,reply,prior)


def on_archive(conn, event, raw_id, inserted):
    window = event['session_id']
    meta = json.loads(event['metadata_json'])
    turn = meta.get('turn_id')
    if not isinstance(turn,str) or not turn:
        return
    if event['role'] == 'user':
        if inserted and event['source'] == 'orangechat':
            select_previous(conn,window,meta.get('previous_assistant_id'))
        return
    reply = meta.get('message_id')
    if not isinstance(reply,str) or not reply:
        return
    if event['source'] == 'serein_chat':
        issued = 0 if meta.get('continuation_retry') else meta.get('issued',0)
        choose(conn,window,turn,reply,issued=issued,raw_id=raw_id)
    elif inserted:
        choose(conn,window,turn,reply,raw_id=raw_id)


def record_effect(conn, branch, relationship, mood, evaluation, stamp, exchange):
    # Keep only the deltas used by the reducer, never another copy of the chat.
    effect = {k:evaluation[k] for k in ('affect_delta','relationship_delta','mood_label','residue','inner_thought')
              if evaluation and k in evaluation}
    data = dict(before=relationship, mood=mood, delta=effect, stamp=stamp, exchange=exchange)
    conn.execute("""INSERT INTO reply_effects(window_id,turn_id,reply_id,profile,session,effect,active)
        VALUES (?,?,?,?,?,?,1)""", (*branch,relationship['profile_id'],mood['session_id'],encode(data)))


def _toggle(conn, row, data, active):
    # Keep inactive observations out of normal persona reads, similarity checks
    # and sampling. Restoring the same branch needs no additional model calls.
    for table in ('persona_exchange_log','persona_events'):
        if active:
            values = data.pop(table,None)
            if values:
                columns = list(values)
                conn.execute(f"INSERT INTO {table} ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
                             tuple(values.values()))
        else:
            entry = conn.execute(f"DELETE FROM {table} WHERE profile_id=? AND session_id=? "
                "AND exchange_hash=? RETURNING *", (row['profile'],row['session'],data['exchange'])).fetchone()
            if entry:
                data[table] = dict(entry)
    conn.execute("UPDATE reply_effects SET active=?,effect=? WHERE id=?", (active,encode(data),row['id']))


def switch_effect(conn, new):
    """Reapply later deltas from the affected point, including other windows.
    Subtracting a delta would lose clamping, decay and the previous mood text.
    """
    changed = conn.execute("""SELECT * FROM reply_effects WHERE window_id=? AND turn_id=?
        AND (active=1 OR reply_id=?) ORDER BY id""", new).fetchall()
    if not changed:
        return
    from .compat.persona_engine import PersonaStateEngine
    first = changed[0]
    profile = first['profile']
    engine = PersonaStateEngine({'serein_database':'','persona':{'profile_id':profile}},initialize=False)
    for row in sorted(changed, key=lambda r: -r['active']):
        _toggle(conn, row, json.loads(row['effect']), row['reply_id']==new[2])
    state = json.loads(first['effect'])['before']
    sessions = {}
    for row in conn.execute("SELECT * FROM reply_effects WHERE profile=? AND id>=? ORDER BY id",
                            (profile,first['id'])):
        data = json.loads(row['effect'])
        session = row['session']
        mood = sessions.setdefault(session,data['mood'])
        data.update(before=state,mood=mood)
        conn.execute('UPDATE reply_effects SET effect=? WHERE id=?',(encode(data),row['id']))
        if row['active'] and data['delta']:
            at = engine._parse_iso(data['stamp'])
            state = engine._apply_global_delta(state,data['delta'],at)
            sessions[session] = engine._apply_session_delta(engine._decay(mood,at),data['delta'],at)
    engine._save_global_state(conn,state)
    for session,mood in sessions.items():
        engine._save_session_state(session,mood,conn=conn)
