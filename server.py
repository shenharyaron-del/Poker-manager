import base64
import gzip
import hashlib
import hmac
import json
import io
import os
import queue
import re
import secrets
import threading
import time
import urllib.error
import urllib.request
from collections import OrderedDict
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

import anthropic
import psycopg2
import psycopg2.pool
from psycopg2.extras import Json
from flask import Flask, Response, jsonify, request, send_from_directory, g as _rg, has_request_context

# Passkeys ("כניסה עם טביעת אצבע") - optional: if the library is missing the rest of the
# app still runs, the passkey endpoints just answer 503.
try:
    import webauthn
    from webauthn.helpers import base64url_to_bytes, bytes_to_base64url
    from webauthn.helpers.structs import (
        AuthenticatorSelectionCriteria, PublicKeyCredentialDescriptor,
        ResidentKeyRequirement, UserVerificationRequirement,
    )
except ImportError:
    webauthn = None

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
DATABASE_URL = os.environ["DATABASE_URL"]
# Unset (the default, real production) means every connection uses Postgres's own default
# search_path (`public`) - unaffected. Set (a staging/local deployment only) prepends this
# schema, so the relational-DB migration's v2 tables resolve there while everything else
# in this file keeps working exactly the same way, just against an isolated copy of the
# data instead of the live one. See RELATIONAL_API_DEFAULT below and .claude/plans.
DB_SCHEMA = os.environ.get("DB_SCHEMA")
DATA_URL_RE = re.compile(r"^data:(image/[a-zA-Z0-9.+-]+);base64,(.+)$", re.DOTALL)
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
# Render sets this automatically to the deployed commit's SHA - lets Settings show
# exactly which version is live, with no separate manual version number to keep in sync.
APP_VERSION = os.environ.get("RENDER_GIT_COMMIT", "local")[:7]
# Per-deployment, not per-database - deliberately read from the environment, not the
# shared app_settings table (which every deployment pointed at this DB would see alike).
# Lets a second Render service (or a local run) serve the exact same index.html with the
# relational-DB migration's client code turned on, for testing, without the real
# production deployment ever picking it up. See .claude/plans and USE_RELATIONAL_API in
# index.html.
RELATIONAL_API_DEFAULT = os.environ.get("RELATIONAL_API_DEFAULT", "true").lower() == "true"
# The one account that's a super admin from the moment it's ever created, with no other
# admin needed to grant it - every other account's role defaults to plain "user".
SUPER_ADMIN_EMAIL = os.environ.get("SUPER_ADMIN_EMAIL", "").strip().lower()
BREVO_API_KEY = os.environ.get("BREVO_API_KEY")
LOGIN_CODE_TTL_MINUTES = 10

app = Flask(__name__, static_folder=None)
app.config["MAX_CONTENT_LENGTH"] = 10 * 1024 * 1024  # 10MB, enough for a chip photo

# ---------- Push instant "state changed" notifications over SSE ----------
# One Queue per connected browser tab; save_state() drops a message in every queue
# right after it commits, so every other open tab refetches within the same second
# instead of waiting for its next poll. Single-process assumption (Render runs one
# instance of this app) - fine for a small poker group, would need a real pub/sub
# (Redis etc.) if this ever ran across multiple instances.
_subscribers = []
_subscribers_lock = threading.Lock()


def _send_changed(msg="changed"):
    with _subscribers_lock:
        subs = list(_subscribers)
    for q in subs:
        try:
            q.put_nowait(msg)
        except queue.Full:
            pass


# At most one "changed" per _BROADCAST_GAP seconds: the first save goes out right away, the
# ones right after it are folded into a single trailing one. Every message makes every open
# phone refetch, so a burst (200 players registering, or all sending their break chip count
# within seconds) used to become one refetch per phone per save - a storm that starved the
# server. The trailing send means the last save is never left unannounced.
# Only under load: below _BUSY_SUBSCRIBERS open phones every save goes out at once, as
# before; from there on the message says "busy", which also makes each phone wait a moment
# at random before refetching (see index.html's EventSource handler).
_BUSY_SUBSCRIBERS = int(os.environ.get("BUSY_SUBSCRIBERS", "40"))
_BROADCAST_GAP = 1.0
_broadcast_lock = threading.Lock()
_broadcast_last = 0.0
_broadcast_pending = False


# Club-level data (clubs, their players, admins, chips, payment links, settings) changes only
# through saves outside /api/v2/games/ - this counter moves with each such save (one server
# process, see __main__), so a phone can ask "anything new since version X?" and a refresh
# skips re-reading every club when nothing changed; it also keys the rights cache below.
_CLUB_VER = [0]
_PROC_START = str(int(time.time()))


def _club_ver():
    return f"{_PROC_START}.{_CLUB_VER[0]}"


def _broadcast_state_changed(origin=""):
    global _broadcast_last, _broadcast_pending
    with _subscribers_lock:
        busy = len(_subscribers) >= _BUSY_SUBSCRIBERS
    if not busy:
        # "changed <origin>": the app tab that saved (X-Origin) skips its own echo - it already
        # has the change, and refetching everything right after each of its saves only
        # crowded the server while that tab's next tap was waiting
        jr = " jr" if "/join-requests" in (request.path if has_request_context() else "") else ""
        _send_changed((f"changed {origin}" if origin else "changed") + jr)
        return
    with _broadcast_lock:
        now = time.time()
        if _broadcast_pending:
            return
        wait = _BROADCAST_GAP - (now - _broadcast_last)
        if wait <= 0:
            _broadcast_last = now
            send_now = True
        else:
            _broadcast_pending = True
            send_now = False
    if send_now:
        _send_changed("changed busy")
        return

    def trailing():
        global _broadcast_last, _broadcast_pending
        with _broadcast_lock:
            _broadcast_last = time.time()
            _broadcast_pending = False
        _send_changed("changed busy")
    timer = threading.Timer(wait, trailing)
    timer.daemon = True
    timer.start()


_INIT_STATEMENTS = (
    "CREATE TABLE IF NOT EXISTS shared_state ("
    "  id INTEGER PRIMARY KEY CHECK (id = 1),"
    "  data TEXT NOT NULL"
    ")",
    "CREATE TABLE IF NOT EXISTS identities ("
    "  client_id TEXT PRIMARY KEY,"
    "  data TEXT NOT NULL"
    ")",
    # id is a content hash (see upload_photo) - uploading the same bytes twice is a
    # harmless no-op instead of storing a duplicate copy.
    "CREATE TABLE IF NOT EXISTS photos ("
    "  id TEXT PRIMARY KEY,"
    "  data TEXT NOT NULL"
    ")",
    # A person's real identity, keyed by email instead of a per-device id - name/photo/
    # phone/role/myPlayers live here so they follow the person across devices, not just
    # the one they first set them up on.
    "CREATE TABLE IF NOT EXISTS accounts ("
    "  email TEXT PRIMARY KEY,"
    "  data TEXT NOT NULL"
    ")",
    # Which device (clientId) is allowed to act as which account without re-entering a
    # login code - written once, right after that device verifies a code for that email.
    "CREATE TABLE IF NOT EXISTS trusted_devices ("
    "  client_id TEXT PRIMARY KEY,"
    "  email TEXT NOT NULL"
    ")",
    # One-time, short-lived hand-off of a logged-in device to another browser on the same
    # phone (Samsung Internet -> Chrome for the app install) - see /api/auth/transfer-token.
    "CREATE TABLE IF NOT EXISTS device_transfers ("
    "  token TEXT PRIMARY KEY,"
    "  client_id TEXT NOT NULL,"
    "  expires_at TIMESTAMP NOT NULL"
    ")",
    # One outstanding login code per email at a time - requesting a new one replaces
    # whatever was there before, and a used or expired code is deleted outright.
    # Passkeys: a fingerprint/face login saved by the phone (synced by Google/iCloud), tied
    # to an email account - a backup way back in when the device's own storage and cookie
    # are gone, without a code by email. See /api/auth/passkey/*.
    "CREATE TABLE IF NOT EXISTS passkeys ("
    "  credential_id TEXT PRIMARY KEY,"
    "  email TEXT NOT NULL,"
    "  public_key TEXT NOT NULL,"
    "  sign_count BIGINT NOT NULL DEFAULT 0,"
    "  created_at TIMESTAMP NOT NULL DEFAULT now()"
    ")",
    # The WebAuthn user handle the passkey was created with - lets the client relabel it
    # on the phone (signalCurrentUserDetails) when the name changes. NULL on rows from
    # before this column; see _passkey_handles.
    "ALTER TABLE passkeys ADD COLUMN IF NOT EXISTS user_handle TEXT",
    # Who opened the table, by id (the creator's player/client id) - table-admin rights go
    # by this, not by created_by_name, which is just a display name anyone could copy.
    # NULL on tables from before this column (those fall back to the name client-side).
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS created_by TEXT",
    # When the table was opened - the quick-access bar only offers tables opened in the
    # last 24 hours. Added without a default first, so tables from before this column stay
    # NULL (unknown) instead of all looking freshly opened; new tables get now().
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ",
    "ALTER TABLE games ALTER COLUMN created_at SET DEFAULT now()",
    # Tonight's treasurer (גזבר הערב) - a player id, NULL = no treasurer. While set, only
    # that player handles the money: rebuys and their cancellation for everyone; a player
    # still ends their own night (see _money_denied).
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS treasurer_id TEXT",
    # A one-off guest's gender (ז / נ in the add-player window) - guests have no roster
    # row to hold it, so it lives on their row for that one game. NULL = not given.
    "ALTER TABLE game_players ADD COLUMN IF NOT EXISTS gender TEXT",
    # how many of each of the club's chips a player left with, when they counted by type
    "ALTER TABLE cashouts ADD COLUMN IF NOT EXISTS chip_counts JSONB",
    # One-time, short-lived WebAuthn challenges (register or login), deleted when used.
    "CREATE TABLE IF NOT EXISTS passkey_challenges ("
    "  id TEXT PRIMARY KEY,"
    "  challenge TEXT NOT NULL,"
    "  email TEXT,"
    "  expires_at TIMESTAMP NOT NULL"
    ")",
    "CREATE TABLE IF NOT EXISTS login_codes ("
    "  email TEXT PRIMARY KEY,"
    "  code TEXT NOT NULL,"
    "  expires_at TIMESTAMP NOT NULL"
    ")",
    # Small key/value store for global admin toggles (see skip_login_verification,
    # require_verify_before_admin_settings) - deliberately separate from the client's
    # shared_state blob, which the server otherwise never has to parse.
    "CREATE TABLE IF NOT EXISTS app_settings ("
    "  key TEXT PRIMARY KEY,"
    "  value TEXT NOT NULL"
    ")",
    # Community-level admin flag, added post-Phase-7 (the admin screen) - a roster player
    # with this set gets table-admin rights (see isTableAdmin/isCommunityAdmin client-side)
    # in every game under that community, on top of the community/game creator who always
    # has them regardless of this flag. ADD COLUMN IF NOT EXISTS is itself idempotent in
    # Postgres, unlike CREATE TABLE above - no DuplicateTable/UniqueViolation handling
    # needed for it.
    "ALTER TABLE roster_players ADD COLUMN IF NOT EXISTS is_admin BOOLEAN NOT NULL DEFAULT false",
    # Used only to pick the right verb gender ("עשה"/"עשתה" etc.) in the table activity
    # feed - 'male' is the default for every existing row and every new one unless set
    # otherwise in player settings.
    "ALTER TABLE roster_players ADD COLUMN IF NOT EXISTS gender TEXT NOT NULL DEFAULT 'male'",
    # A photo an admin set for a player who has no linked account (added by hand) - such a
    # row has no globalPlayers entry to hold one. A linked account's own photo wins.
    "ALTER TABLE roster_players ADD COLUMN IF NOT EXISTS photo TEXT NULL",
    # The 3 quick-buyin amounts shown on every buy-in button in this community (plus
    # "אחר" for anything else) - NULL means "use the app default" (client-side
    # DEFAULT_BUYIN_AMOUNTS), so existing communities don't need a migration/backfill.
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS buyin_amounts JSONB",
    # Whether the rebuy buttons also offer "אחר" (any amount). NULL = yes (the old behaviour).
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS buyin_allow_other BOOLEAN",
    # A player-to-player transfer: the payment app the payer opened for it ('bit' / 'paybox',
    # NULL if ticked by hand) and whether the receiver confirmed getting it (the blue tick).
    "ALTER TABLE player_payments ADD COLUMN IF NOT EXISTS app TEXT",
    "ALTER TABLE player_payments ADD COLUMN IF NOT EXISTS confirmed BOOLEAN NOT NULL DEFAULT FALSE",
    # Who actually tapped the button for this buy-in, when it differs from the player it's
    # for (an admin buying in on someone else's behalf from the admin screen) - NULL for
    # the common case (a player buying in for themselves), matching game_events' own
    # actor_name/"ע\"י X" convention so the activity feed can attribute admin-performed
    # buy-ins the same way it already does for the 4 event-log-only action types.
    "ALTER TABLE buyins ADD COLUMN IF NOT EXISTS actor_name TEXT",
    # A small event log for the table screen's activity feed - only for actions that would
    # otherwise leave no trace at all once done (a deleted buy-in, a player returned to the
    # table, a seat removed outright, the whole night declared over): unlike a buy-in or a
    # cash-out, which are already permanently recorded as their own rows and can just be
    # read back out, these are here-and-gone mutations/deletions with nothing left to derive
    # a feed entry from afterward. actor_name is who actually performed the action (may
    # differ from player_id - an admin acting on someone else's behalf, see the admin
    # screen), for the feed's own "בשם X" attribution.
    "CREATE TABLE IF NOT EXISTS game_events ("
    "  id TEXT PRIMARY KEY,"
    "  game_id TEXT REFERENCES games(id) ON DELETE CASCADE,"
    "  ts TIMESTAMPTZ NOT NULL DEFAULT now(),"
    "  type TEXT NOT NULL,"
    "  player_id TEXT,"
    "  actor_name TEXT,"
    "  amount NUMERIC"
    ")",
    "CREATE INDEX IF NOT EXISTS game_events_game_id_idx ON game_events(game_id)",
    # Group Bit links - same shape and same reasoning as paybox_links above, added later
    # so a community can offer either (or both) as its shared group-payment option.
    "CREATE TABLE IF NOT EXISTS bit_links ("
    "  id TEXT PRIMARY KEY,"
    "  community_id TEXT REFERENCES communities(id) ON DELETE CASCADE,"
    "  name TEXT,"
    "  link TEXT"
    ")",
    "CREATE INDEX IF NOT EXISTS bit_links_community_id_idx ON bit_links(community_id)",
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS active_bit_link_id TEXT",
    # When the club was created - for ordering the home screen's club list. Rows that
    # existed before this column get the migration time; the client falls back to the
    # date of a club's first game for those (see renderHome).
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT now()",
    # The club profile's tournament settings (buy-in, chips, re-buys, blind structure,
    # payouts) - one JSON object the client owns; NULL = the client's defaults.
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS tournament_settings JSONB",
    # A night is 'cash' (as always) or 'tournament'; a tournament carries its own copy of the
    # club's tournament settings, taken when it's opened (and editable for that night only),
    # so changing the club's profile later never rewrites a night already played.
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS game_type TEXT NOT NULL DEFAULT 'cash'",
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS tournament_settings JSONB",
    # A finished night is locked (no edits, no delete) - see _game_locked; a club admin can
    # unlock it (unlocked = true), and closing the night again locks it again.
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS unlocked BOOLEAN NOT NULL DEFAULT FALSE",
    # The blind clock of a started tournament: {startedAt, pausedAt, pausedTotal, offset,
    # pauseReason} in server ms - every phone works the level and time left out of these
    # and the blind structure, so nothing ticks on the server.
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS tournament_state JSONB",
    # A club may keep two chip sets: chip_values/chip_ratio always hold the one being played
    # with (chip_set_active says whether that's set 1 or 2), the other waits in chip_set_alt.
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS chip_set_active INTEGER NOT NULL DEFAULT 1",
    "ALTER TABLE communities ADD COLUMN IF NOT EXISTS chip_set_alt JSONB",
    # The final result of a tournament night (see v2_tournament_finish): places, prizes, deal.
    "ALTER TABLE games ADD COLUMN IF NOT EXISTS tournament_results JSONB",
    # During the tournament: when a player went out (and in which level), their last chip
    # count (and at which break - chips_key), and a re-buy / add-on they asked for (pending).
    # Re-buys and add-ons themselves are buyins rows ('rb:<game>:<player>:<ms>', 'ao:<game>:<player>').
    "ALTER TABLE tournament_registrations ADD COLUMN IF NOT EXISTS busted_at TIMESTAMPTZ",
    "ALTER TABLE tournament_registrations ADD COLUMN IF NOT EXISTS bust_level INT",
    "ALTER TABLE tournament_registrations ADD COLUMN IF NOT EXISTS chips NUMERIC",
    "ALTER TABLE tournament_registrations ADD COLUMN IF NOT EXISTS chips_key TEXT",
    "ALTER TABLE tournament_registrations ADD COLUMN IF NOT EXISTS chips_level INT",
    "ALTER TABLE tournament_registrations ADD COLUMN IF NOT EXISTS pending_action TEXT",
    # Who asked to play a tournament night, and who the table's admin let in. 'approved'
    # means registered and paid the entry - that buy-in is a buyins row (id 'reg:<game>:<player>').
    "CREATE TABLE IF NOT EXISTS tournament_registrations ("
    "  game_id TEXT REFERENCES games(id) ON DELETE CASCADE,"
    "  player_id TEXT NOT NULL,"
    "  name TEXT,"
    "  status TEXT NOT NULL DEFAULT 'pending',"
    "  requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),"
    "  approved_at TIMESTAMPTZ,"
    "  PRIMARY KEY (game_id, player_id)"
    ")",
    # Super Admin's own cheat-sheet of the 3rd-party services this app depends on (hosting,
    # DB, email, the Claude API, source control) - not app data at all, so it's gated by
    # _require_super_admin on every endpoint rather than living under any community/game.
    # sort_order is set once at insert time (row count at that moment) and never
    # resequenced - stable manual ordering without an extra reorder endpoint.
    "CREATE TABLE IF NOT EXISTS third_party_services ("
    "  id TEXT PRIMARY KEY,"
    "  name TEXT NOT NULL,"
    "  url TEXT,"
    "  username TEXT,"
    "  password TEXT,"
    "  sort_order INTEGER NOT NULL DEFAULT 0"
    ")",
    # Groups services under a heading (e.g. "Database" above Supabase) - NULL for one with
    # no category yet, listed ungrouped rather than under a synthetic "other" bucket.
    "ALTER TABLE third_party_services ADD COLUMN IF NOT EXISTS category TEXT",
    # cron-job.org pings /api/version every 10 minutes so Render's free tier never spins
    # the server down (the in-app ping only runs while someone has the app open). Added
    # once, by name, at the end of the list; the Super Admin fills in the login from the
    # list's own edit button.
    # A device asking to be a club's existing player (same name, already linked to someone
    # else's phone) - it waits until someone sitting at an open table in that club (or a
    # club admin) approves or rejects it. See the join-request endpoints.
    "CREATE TABLE IF NOT EXISTS join_requests ("
    "  id TEXT PRIMARY KEY,"
    "  community_id TEXT REFERENCES communities(id) ON DELETE CASCADE,"
    "  game_id TEXT,"
    "  player_id TEXT NOT NULL,"
    "  client_id TEXT NOT NULL,"
    "  name TEXT NOT NULL,"
    "  status TEXT NOT NULL DEFAULT 'pending',"
    "  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),"
    "  decided_by_name TEXT,"
    "  decided_at TIMESTAMPTZ"
    ")",
    "CREATE INDEX IF NOT EXISTS join_requests_community_idx ON join_requests(community_id)",
    # The name the newcomer signed up with ("אורן כהן") - the club's row may be shorter
    # ("אורן"); the approve window shows both.
    "ALTER TABLE join_requests ADD COLUMN IF NOT EXISTS requester_name TEXT",
    # Saves that failed on a player's phone (after its retries) - reported by the app so
    # the super admin can see what actually goes wrong at the table. Kept short: the
    # oldest rows are trimmed on insert (see report_client_error).
    "CREATE TABLE IF NOT EXISTS client_errors ("
    "  id BIGSERIAL PRIMARY KEY,"
    "  ts TIMESTAMPTZ NOT NULL DEFAULT now(),"
    "  client_id TEXT,"
    "  name TEXT,"
    "  action TEXT,"
    "  status INTEGER,"
    "  message TEXT,"
    "  app_version TEXT,"
    "  user_agent TEXT"
    ")",
    "INSERT INTO third_party_services (id, name, url, category, sort_order) "
    "SELECT 'cronjob-keepalive', 'cron-job.org', 'https://console.cron-job.org/jobs', 'Keep-alive', "
    "COALESCE(MAX(sort_order), -1) + 1 FROM third_party_services "
    "WHERE NOT EXISTS (SELECT 1 FROM third_party_services WHERE name = 'cron-job.org') "
    "ON CONFLICT (id) DO NOTHING",
)


# Arbitrary constant, just needs to be unique within this DB - identifies the advisory
# lock _ensure_schema takes below (see its own comment).
_SCHEMA_INIT_LOCK_ID = 727310981


def _ensure_schema(conn):
    with conn.cursor() as cur:
        # Session-level advisory lock serializes this whole function across concurrent
        # connections - without it, two processes racing to run this same multi-statement
        # DDL sequence at once (e.g. the old and new instance briefly overlapping during a
        # Render deploy, since _get_pool() runs this eagerly at startup - see its own
        # comment) can deadlock against each other, not just the simpler "both try to
        # CREATE the same table" race the except clauses below already handled - that
        # deadlock crashed the whole deploy (DeadlockDetected, reported live).
        #
        # Non-blocking pg_try_advisory_lock in a short bounded retry loop, NOT the plain
        # blocking pg_advisory_lock this used to call directly - a stale/slow lock-holder
        # (confirmed live: almost certainly a local dev session whose connection didn't
        # clean up after itself) left that blocking call hanging until the connection's
        # own statement_timeout killed it with QueryCanceled, which had no handler and
        # crashed the ENTIRE production deploy over a lock meant to prevent a much smaller
        # problem. If every attempt here still fails, proceed WITHOUT the lock rather than
        # crash - the DuplicateTable/UniqueViolation handling below already covers the
        # actual race this lock guards against, just without the extra protection against
        # the rarer deadlock case, which is a far better trade than taking the whole
        # server down.
        got_lock = False
        for _ in range(10):
            cur.execute("SELECT pg_try_advisory_lock(%s)", (_SCHEMA_INIT_LOCK_ID,))
            got_lock = cur.fetchone()[0]
            if got_lock:
                break
            time.sleep(1)
        try:
            # CREATE TABLE IF NOT EXISTS isn't fully race-safe in Postgres on its own - two
            # connections can both see "doesn't exist yet" and both try to create it, and
            # the loser gets a duplicate-key error on the system catalog instead of
            # silently doing nothing. That's harmless (the table exists either way) but
            # would otherwise surface as a real 500 to whoever's request lost the race -
            # kept as a second layer of defense even with the advisory lock above, in case
            # some other connection ever touches these tables outside this function.
            #
            # Catches ANY psycopg2 error here, not just DuplicateTable/UniqueViolation -
            # confirmed live as DeadlockDetected (two Render instances running this exact
            # DDL sequence concurrently during a normal rolling deploy - NOT just when the
            # advisory lock above failed to serialize them, since a process that loses that
            # 10s race above proceeds unlocked by design - see that comment), which this
            # didn't catch, so it escaped the loop and reached the finally block below with
            # the transaction already aborted - pg_advisory_unlock then raised a SECOND
            # exception (InFailedSqlTransaction) that crashed the whole process before it
            # ever bound to a port. Logged (not silent) so a genuine DDL bug is still
            # visible, but never fatal - whichever instance actually wins converges the
            # schema either way, this one just moves on to the next statement.
            #
            # Each statement runs under its own savepoint: a plain rollback here undid every
            # statement before the failing one too (they all share one transaction), so a
            # new table listed before a statement that failed on this DB was never created.
            for statement in _INIT_STATEMENTS:
                try:
                    cur.execute("SAVEPOINT schema_stmt")
                    cur.execute(statement)
                    cur.execute("RELEASE SAVEPOINT schema_stmt")
                except psycopg2.Error as e:
                    try:
                        cur.execute("ROLLBACK TO SAVEPOINT schema_stmt")
                    except psycopg2.Error:
                        conn.rollback()
                    if not isinstance(e, (psycopg2.errors.DuplicateTable, psycopg2.errors.UniqueViolation)):
                        app.logger.warning("_ensure_schema: statement failed, continuing: %s", e)
        finally:
            if got_lock:
                try:
                    cur.execute("SELECT pg_advisory_unlock(%s)", (_SCHEMA_INIT_LOCK_ID,))
                except psycopg2.Error:
                    # Best-effort - if the transaction is still in a bad state even for
                    # this, the session-level lock still releases on its own once this
                    # connection eventually closes. Not worth crashing startup over.
                    conn.rollback()
    conn.commit()


# A small pool of connections instead of one shared connection serialized behind a
# single lock. One shared connection meant every request - reads and writes, from
# completely different players - had to wait in line behind every other in-flight
# request, even though Postgres itself already handles real concurrent access safely
# (save_state's atomic UPSERT correctly resolves conflicting writes to the same row on
# its own). That self-imposed serialization is what turned into multi-second waits to
# add a player or buy in when several phones were active near-simultaneously at the
# table. Separate pooled connections remove that artificial bottleneck.
_MIN_POOL_CONNS = 3
_MAX_POOL_CONNS = 10
_db_pool = None
_db_pool_lock = threading.Lock()
# psycopg2's ThreadedConnectionPool doesn't queue: the 11th concurrent getconn() raises
# PoolError immediately, which surfaced as a 500 on whichever request was unlucky during a
# burst (every phone at the table refreshing at once after an SSE "changed" event). This
# semaphore makes callers wait briefly for a free connection instead, and only fail after
# a real timeout.
_pool_slots = threading.BoundedSemaphore(_MAX_POOL_CONNS)
# Reads (every phone's refresh after each save) may use all but 3 of the connections - a
# save (a buy-in, an exit) never waits behind a refresh storm for a free one.
_read_slots = threading.BoundedSemaphore(max(1, _MAX_POOL_CONNS - 3))
_POOL_WAIT_SECONDS = 15


def _get_pool():
    global _db_pool
    with _db_pool_lock:
        if _db_pool is None:
            connect_kwargs = {"options": f"-c search_path={DB_SCHEMA},public"} if DB_SCHEMA else {}
            # TCP keepalives, so a connection quietly dropped along the way (an idle
            # timeout between here and Supabase) is noticed instead of hanging a request.
            connect_kwargs.update(keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3)
            pool = psycopg2.pool.ThreadedConnectionPool(_MIN_POOL_CONNS, _MAX_POOL_CONNS, DATABASE_URL, **connect_kwargs)
            conn = pool.getconn()
            try:
                _ensure_schema(conn)
            finally:
                pool.putconn(conn)
            _db_pool = pool
    return _db_pool


def _warm_pool():
    try:
        _get_pool()
    except Exception as e:
        print(f"[startup] DB pool not opened yet ({type(e).__name__}: {e}) - will open on the first request", flush=True)


class DbBusyError(Exception):
    pass


# When each pooled connection was last handed back - one unused for a while (the server
# stays up all day; the games are in the evening) may have been closed on Supabase's side,
# and the first save on it used to fail ("שמירה נכשלה"). Such a connection is checked with
# a one-line query first and replaced if it's dead.
_conn_last_used = {}
_CONN_CHECK_AFTER_IDLE_SECONDS = 60


def _healthy_conn(pool):
    for _ in range(3):
        conn = pool.getconn()
        idle = time.time() - _conn_last_used.get(id(conn), 0)
        if not conn.closed and idle < _CONN_CHECK_AFTER_IDLE_SECONDS:
            return conn
        if not conn.closed:
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                conn.rollback()
                return conn
            except psycopg2.Error:
                pass
        pool.putconn(conn, close=True)
    return pool.getconn()


def _reuse_conn_here():
    """A save (POST/PUT/PATCH/DELETE on the API) keeps ONE pooled connection for the whole
    request: its rights check, lock check, money check and the write itself used to take a
    connection each - with the database far away (Supabase), every extra checkout, idle
    ping and commit was another round trip, and a buy-in took seconds to confirm."""
    return (has_request_context() and request.method in ("POST", "PUT", "PATCH", "DELETE")
            and request.path.startswith("/api/v2/"))


def get_db():
    if _reuse_conn_here():
        held = getattr(_rg, "_req_db", None)
        if held is None:
            return _get_db_fresh(keep=True)
        return _get_db_held(held)
    return _get_db_fresh(keep=False)


@contextmanager
def _get_db_held(conn):
    # nested uses (a helper that opens its own block inside another one) share the outer
    # block's transaction - only the outermost block ends it
    depth = getattr(_rg, "_db_depth", 0)
    _rg._db_depth = depth + 1
    try:
        yield conn
    except psycopg2.Error as e:
        if isinstance(e, (psycopg2.DataError, psycopg2.IntegrityError)) and not conn.closed:
            conn.rollback()
        else:
            _release_req_db(close=True)
        raise
    finally:
        _rg._db_depth = depth   # the transaction stays open until a block commits / the request ends


def _done_reading(conn):
    """End of a read-only check (rights, lock, treasurer): on the request's own connection the
    read just stays in the transaction the write commits - a COMMIT here was one more round
    trip to the database for nothing. Anything left over is rolled back when the request
    hands the connection back."""
    if has_request_context() and getattr(_rg, "_req_db", None) is conn:
        return
    conn.commit()


def _release_req_db(close=False):
    conn = getattr(_rg, "_req_db", None)
    if conn is None:
        return
    _rg._req_db = None
    _conn_last_used[id(conn)] = time.time()
    try:
        _get_pool().putconn(conn, close=close or conn.closed)
    finally:
        _pool_slots.release()


@app.teardown_request
def _teardown_req_db(exc):
    _release_req_db()


@contextmanager
def _get_db_fresh(keep):
    pool = _get_pool()
    # an API read (a refresh) waits for a read slot first - 3 connections stay for saves
    is_read = has_request_context() and request.method == "GET" and request.path.startswith("/api/")
    if is_read and not _read_slots.acquire(timeout=_POOL_WAIT_SECONDS):
        raise DbBusyError("database connection pool exhausted")
    if not _pool_slots.acquire(timeout=_POOL_WAIT_SECONDS):
        if is_read:
            _read_slots.release()
        raise DbBusyError("database connection pool exhausted")
    try:
        conn = _healthy_conn(pool)
    except Exception:
        _pool_slots.release()
        if is_read:
            _read_slots.release()
        raise
    if keep:
        _rg._req_db = conn
        _rg._db_checkouts = getattr(_rg, "_db_checkouts", 0) + 1
        with _get_db_held(conn) as c:
            yield c
        return
    close_bad = False
    try:
        yield conn
    except psycopg2.Error as e:
        # A data error (bad value, constraint violation) leaves the connection itself
        # healthy - just roll back and return it. Anything else means the connection is in
        # a bad/unknown state (e.g. an idle timeout on Supabase's side): close it instead
        # of returning it to the pool, so the pool opens a fresh one next time.
        if isinstance(e, (psycopg2.DataError, psycopg2.IntegrityError)) and not conn.closed:
            conn.rollback()
        else:
            close_bad = True
        raise
    finally:
        _conn_last_used[id(conn)] = time.time()
        pool.putconn(conn, close=close_bad)
        _pool_slots.release()
        if is_read:
            _read_slots.release()


@app.before_request
def _start_req_timer():
    _rg._t0 = time.time()


@app.after_request
def _time_api_request(response):
    # how long the server spent on a save - in the response (Server-Timing) and, when slow,
    # in the log, so a "the buy-in took ages" can be told apart: the server, or the phone's line
    t0 = getattr(_rg, "_t0", None)
    if t0 is not None and request.path.startswith("/api/v2/"):
        ms = int((time.time() - t0) * 1000)
        response.headers["Server-Timing"] = f"app;dur={ms}"
        if ms > 700 and request.method in ("POST", "PUT", "PATCH", "DELETE"):
            print(f"slow save: {request.method} {request.path} {ms}ms", flush=True)
    return response


@app.after_request
def _after_api_request(response):
    # A save went through: tell every open app right away (SSE) instead of leaving the
    # other phones to notice on their next 6-second poll.
    if (request.path.startswith("/api/v2/") and request.method in ("POST", "PUT", "PATCH", "DELETE")
            and 200 <= response.status_code < 300):
        if not request.path.startswith("/api/v2/games/"):
            _CLUB_VER[0] += 1   # a club-level save: clubs / rights may have changed
        _broadcast_state_changed(re.sub(r"[^A-Za-z0-9]", "", request.headers.get("X-Origin", ""))[:24])
    # Compress the bigger JSON answers (clubs, games) - phones on a mobile network.
    if (response.mimetype == "application/json" and response.status_code == 200 and not response.direct_passthrough
            and "gzip" in request.headers.get("Accept-Encoding", "") and "Content-Encoding" not in response.headers):
        data = response.get_data()
        if len(data) > 1400:
            response.set_data(gzip.compress(data, 5))
            response.headers["Content-Encoding"] = "gzip"
            response.headers["Vary"] = "Accept-Encoding"
    return response


# Every unhandled error comes back as JSON instead of Flask's HTML error page, so the
# client's v2Fetch can show/log a real message. Bad input that slipped past validation
# (a value Postgres rejects) is the caller's fault - 400, not 500.
@app.errorhandler(DbBusyError)
def _handle_db_busy(e):
    return jsonify({"error": "server busy, try again"}), 503


@app.errorhandler(psycopg2.DataError)
def _handle_db_data_error(e):
    return jsonify({"error": "invalid data"}), 400


@app.errorhandler(psycopg2.IntegrityError)
def _handle_db_integrity_error(e):
    # e.g. a foreign key to a game/community that no longer exists
    return jsonify({"error": "referenced record not found or duplicate"}), 409


@app.errorhandler(500)
def _handle_internal_error(e):
    return jsonify({"error": "internal server error"}), 500


# ---------- Input validation helpers ----------
# Money/chip values arrive as JSON from the client; anything that isn't a finite number in
# range is rejected up front instead of being stored (or blowing up as a DB error).
_MAX_AMOUNT = 1_000_000


def _valid_amount(value, allow_zero=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if value != value or value in (float("inf"), float("-inf")):
        return False
    return (value >= 0 if allow_zero else value > 0) and value <= _MAX_AMOUNT


def _valid_id(value):
    return isinstance(value, str) and 0 < len(value) <= 64


# A table seats 9 around the felt, plus a 10th seat (index 9) the client opens once those
# 9 are taken (shown on the player screen only, never on the table).
_MAX_SEATS = 10
_LEGACY_MAX_SEATS = 10


# In-memory mirror of the `shared_state` row plus its hash. GET /api/state and GET
# /api/state/hash are polled constantly (every refresh tick, every syncBeforeMutate call
# before a table action) but the data itself rarely changes between polls - serving both
# straight from here means those reads never touch Postgres at all, only save_state()
# does. Valid only because Render runs a single instance of this process; a multi-instance
# deployment would need a shared cache (Redis etc.) instead, since each instance would
# otherwise carry its own out-of-sync copy.
_state_cache = None
_state_hash_cache = None
_state_cache_lock = threading.Lock()


def _default_state_json():
    return json.dumps({"communities": [], "games": []})


def _load_state_from_db():
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT data FROM shared_state WHERE id = 1")
            row = cur.fetchone()
        conn.commit()
    return row[0] if row else _default_state_json()


def _get_cached_state():
    global _state_cache, _state_hash_cache
    with _state_cache_lock:
        if _state_cache is not None:
            return _state_cache, _state_hash_cache
    # Cache miss (first request since this process started) - fill it from the DB. Two
    # requests racing here at startup both hit the DB once each, harmlessly.
    data = _load_state_from_db()
    state_hash = hashlib.md5(data.encode("utf-8")).hexdigest()
    with _state_cache_lock:
        # A save may have filled the cache while we were reading - its value is newer
        # than ours, so keep it instead of overwriting it with what we just read.
        if _state_cache is not None:
            return _state_cache, _state_hash_cache
        _state_cache = data
        _state_hash_cache = state_hash
    return data, state_hash


def _set_cached_state(data):
    global _state_cache, _state_hash_cache
    with _state_cache_lock:
        _state_cache = data
        _state_hash_cache = hashlib.md5(data.encode("utf-8")).hexdigest()


@app.route("/")
def index():
    # Always revalidate with the server before using a cached copy, so a deploy is picked
    # up on the next reload instead of a phone browser silently reusing old JS indefinitely.
    # Flask still sets ETag/Last-Modified, so an unchanged file comes back as a cheap 304.
    # The share-preview tags (og:url/og:image) need absolute URLs, so they're written
    # against this request's own host - a hardcoded host broke the WhatsApp invite
    # preview image once the app moved to a different Render service.
    global _index_html_cache
    if _index_html_cache is None:
        with open(os.path.join(STATIC_DIR, "index.html"), encoding="utf-8") as f:
            _index_html_cache = f.read()
    base = "https://" + request.host if request.host and not request.host.startswith(("127.", "localhost")) else request.host_url.rstrip("/")
    # Per host: the page with that host's share-preview URLs, its ETag and a gzipped copy.
    # The ETag makes a reopen with nothing new a 304 with no body, and gzip cuts the ~800KB
    # page to ~230KB - before, every open (and every open from WhatsApp's own browser,
    # which keeps nothing) downloaded the whole page uncompressed.
    page = _index_pages.get(base)
    if page is None:
        html = _index_html_cache.replace(OG_PLACEHOLDER_ORIGIN, base).encode("utf-8")
        page = _index_pages[base] = (html, hashlib.sha1(html).hexdigest(), gzip.compress(html, 6))
    html, etag, gz = page
    if request.if_none_match.contains(etag):
        response = app.response_class(status=304)
    elif "gzip" in request.headers.get("Accept-Encoding", ""):
        response = app.response_class(gz, mimetype="text/html")
        response.headers["Content-Encoding"] = "gzip"
    else:
        response = app.response_class(html, mimetype="text/html")
    response.set_etag(etag)
    response.headers["Vary"] = "Accept-Encoding"
    response.headers["Cache-Control"] = "no-cache, must-revalidate"
    return response


_index_html_cache = None
_index_pages = {}
OG_PLACEHOLDER_ORIGIN = "https://poker-manager-7irt.onrender.com"


@app.route("/static/<path:filename>")
def static_files(filename):
    response = send_from_directory(STATIC_DIR, filename)
    response.headers["Cache-Control"] = "no-cache, must-revalidate"
    return response


@app.route("/sw.js")
def service_worker():
    # Served from the root path (not /static/) so its default scope covers the whole
    # origin - a service worker registered from a subpath can only control pages under
    # that same subpath.
    response = send_from_directory(STATIC_DIR, "sw.js")
    response.headers["Cache-Control"] = "no-cache, must-revalidate"
    return response


@app.route("/api/qr")
def qr_svg():
    # An SVG QR code for the table-invite screen ("הזמנה דרך QR") - drawn here so the
    # client needs no QR library. Only short http(s) links are encoded.
    text = request.args.get("text", "")
    if not text.startswith(("http://", "https://")) or len(text) > 500:
        return jsonify({"error": "bad text"}), 400
    import segno
    buf = io.BytesIO()
    segno.make(text, error="m").save(buf, kind="svg", scale=8, border=2, dark="#000", light="#fff", xmldecl=False)
    response = app.response_class(buf.getvalue(), mimetype="image/svg+xml")
    response.headers["Cache-Control"] = "public, max-age=86400"
    return response


@app.route("/api/version")
def version():
    return jsonify({"version": APP_VERSION, "relationalApiEnabled": RELATIONAL_API_DEFAULT})


# In relational mode communities/games live in their own tables and are served per caller
# by /api/v2 (see _visible_community_ids) - the legacy blob still carries an old copy of
# every one of them, so serving it as-is would hand every group to anyone. Strip them.
_stripped_state_cache = (None, None)


def _public_state(data, state_hash):
    global _stripped_state_cache
    if not RELATIONAL_API_DEFAULT:
        return data
    cached_hash, cached = _stripped_state_cache
    if cached_hash == state_hash:
        return cached
    parsed = _json_or_empty(data)
    parsed["communities"] = []
    parsed["games"] = []
    parsed["globalPlayers"] = _public_global_players(parsed.get("globalPlayers"))
    stripped = json.dumps(parsed)
    _stripped_state_cache = (state_hash, stripped)
    return stripped


def _public_global_players(players):
    # Keyed by person id - served keyed by its public stand-in (see _pub). Entries saved
    # before that are keyed by the real id; one saved since (already public) wins.
    if not isinstance(players, dict):
        return {}
    out = {}
    for key, value in players.items():
        if isinstance(key, str) and not key.startswith(_PUB_PREFIX):
            out[_pub(key)] = value
    for key, value in players.items():
        if isinstance(key, str) and key.startswith(_PUB_PREFIX):
            out[key] = value
    return out


def _merge_legacy_save(posted):
    """In relational mode the blob only still holds per-person extras (globalPlayers:
    photo, phone, seat position) and the super admin's avatar library. A save may change a
    person's entry only when it's the caller's own, or the caller is a super admin or an
    admin of a club that person plays in; the rest only a super admin. Everything else is
    kept as stored - clubs and games live in their own tables."""
    caller = _caller()
    current_data, _ = _get_cached_state()
    current = _json_or_empty(current_data)
    players = _public_global_players(current.get("globalPlayers"))
    posted_players = posted.get("globalPlayers") if isinstance(posted.get("globalPlayers"), dict) else {}
    changed = {_pub(k): v for k, v in posted_players.items()
               if isinstance(k, str) and players.get(_pub(k)) != v}
    if changed and not caller["is_super"]:
        allowed = {_pub(i) for i in caller["ids"]}
        others = [k for k in changed if k not in allowed]
        if others:
            # Whose (real id) each other key is, and in which clubs - a club admin may set
            # the photo/phone of that club's players.
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT DISTINCT client_id, community_id FROM roster_players WHERE client_id IS NOT NULL")
                    clubs_of = {}
                    for client_id, community_id in cur.fetchall():
                        clubs_of.setdefault(_pub(client_id), set()).add(community_id)
                    admin_of = {}
                    for key in others:
                        for community_id in clubs_of.get(key, ()):
                            if community_id not in admin_of:
                                admin_of[community_id] = _rights(cur, caller, community_id)["community_admin"]
                            if admin_of[community_id]:
                                allowed.add(key)
                                break
                conn.commit()
        changed = {k: v for k, v in changed.items() if k in allowed}
    players.update(changed)
    current["globalPlayers"] = players
    if caller["is_super"]:
        for key, value in posted.items():
            if key not in ("communities", "games", "globalPlayers"):
                current[key] = value
    return json.dumps(current)


@app.route("/api/state", methods=["GET"])
def get_state():
    data, state_hash = _get_cached_state()
    return _public_state(data, state_hash), 200, {"Content-Type": "application/json"}


@app.route("/api/state/hash")
def get_state_hash():
    # The client polls /api/state every few seconds and on every SSE "changed" event, but
    # the state (including every player's photo, base64-encoded) usually hasn't actually
    # changed between polls - resending the full multi-hundred-KB blob every time burns
    # through bandwidth fast with several phones open over a whole poker night.
    #
    # The natural fix is a conditional GET (ETag + 304), but Render's edge (Cloudflare)
    # silently strips a custom ETag response header before it reaches the browser, so
    # that never actually worked - the client could never learn what the last ETag was.
    # This tiny endpoint sidesteps that: the client fetches just this hash first (a
    # plain, tiny JSON body - confirmed to pass through untouched, unlike the header) and
    # only fetches the full /api/state when the hash has actually changed.
    _, state_hash = _get_cached_state()
    return jsonify({"hash": state_hash})


# Serializes "write the row, then update the in-memory cache" so two concurrent saves can't
# commit in one order and update the cache in the other - that left the cache (and the hash
# every client builds its next save on) permanently out of step with the DB, so every later
# baseHash save 409'd until the process restarted.
_state_write_lock = threading.Lock()


@app.route("/api/state", methods=["POST"])
def save_state():
    data = request.get_data(as_text=True)
    try:
        parsed = json.loads(data)  # reject anything that isn't valid JSON before storing it
    except ValueError:
        return jsonify({"error": "invalid JSON"}), 400
    if not isinstance(parsed, dict):
        return jsonify({"error": "state must be a JSON object"}), 400
    with _state_write_lock:
        if RELATIONAL_API_DEFAULT:
            data = _merge_legacy_save(parsed)
        return _save_state_locked(data)


def _save_state_locked(data):
    # Optional optimistic-concurrency check: the client sends the hash of the state it
    # built this save on top of. If the shared state has moved on since then (another
    # device saved first), reject instead of silently overwriting whatever they just
    # changed - the client re-syncs, reapplies its own change on the new base, and
    # retries. Callers that don't pass this skip the check entirely (unchanged behavior).
    base_hash = request.args.get("baseHash")
    with get_db() as conn:
        with conn.cursor() as cur:
            if base_hash:
                # Fold the check into the write itself as a single atomic statement
                # instead of a separate SELECT then WRITE - Postgres's own row lock
                # makes this check-and-write atomic on its own, one round trip instead
                # of two. rowcount is 0 only when a row already existed and its hash
                # didn't match (a real conflict) - a first-ever insert always proceeds.
                cur.execute(
                    "INSERT INTO shared_state (id, data) VALUES (1, %s) "
                    "ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data "
                    "WHERE md5(shared_state.data) = %s",
                    (data, base_hash),
                )
                if cur.rowcount == 0:
                    conn.commit()
                    return jsonify({"conflict": True}), 409
            else:
                cur.execute(
                    "INSERT INTO shared_state (id, data) VALUES (1, %s) "
                    "ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data",
                    (data,),
                )
        conn.commit()
    _set_cached_state(data)
    _broadcast_state_changed()
    # Hand back the hash of what was just saved so the client can use it as next save's
    # baseHash without an extra round trip to re-fetch it (see mutateAndSave). Computed
    # locally from `data` rather than read back from the shared cache, since a concurrent
    # request could update that cache in between and hand back the wrong hash.
    new_hash = hashlib.md5(data.encode("utf-8")).hexdigest()
    return jsonify({"ok": True, "hash": new_hash})


# Each open stream holds one of the server's threads (see __main__). A phone that went to
# the background, or reopened the app, can leave its old stream open on our side for a long
# time - Render's proxy keeps the connection to us alive - and enough of those once took
# every thread, so the server stopped answering anything ("טוען נתונים משותפים" forever).
# So a stream ends by itself after _SSE_MAX_SECONDS; the browser's EventSource reconnects
# on its own (after "retry" ms), and the periodic refresh covers that short gap.
_SSE_MAX_SECONDS = 50


@app.route("/api/events")
def events():
    def stream():
        q = queue.Queue(maxsize=10)
        with _subscribers_lock:
            _subscribers.append(q)
        try:
            yield "retry: 2000\n: connected\n\n"
            deadline = time.time() + _SSE_MAX_SECONDS
            while True:
                left = deadline - time.time()
                if left <= 0:
                    return
                try:
                    msg = q.get(timeout=min(15, left))
                    yield f"data: {msg}\n\n"
                except queue.Empty:
                    yield ": keep-alive\n\n"  # keeps the connection from idling out
        finally:
            with _subscribers_lock:
                if q in _subscribers:
                    _subscribers.remove(q)

    return Response(
        stream(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ---------- /api/v2: clubs and games in their own tables (schema.sql) ----------
# What the app reads and writes. The legacy /api/state blob above only still carries the
# per-person extras and the avatar library (see _merge_legacy_save).


def _num(x):
    # NUMERIC columns come back from psycopg2 as Decimal, which Flask's JSON encoder
    # silently renders as a JSON string ("0.25") instead of a number - matches neither
    # the original blob's plain numbers nor what client-side arithmetic expects.
    return float(x) if x is not None else None


def _row_to_community(row):
    (cid, name, created_by, created_by_name, chip_ratio, active_paybox_link_id,
     settlement_default, updated_at, last_participants, buyin_amounts, active_bit_link_id,
     created_at, tournament_settings, buyin_allow_other, chip_set_active, chip_set_alt) = row
    return {
        "chipSetActive": chip_set_active or 1, "chipSetAlt": chip_set_alt,
        "id": cid, "name": name, "createdBy": _pub(created_by), "createdByName": created_by_name,
        "chipRatio": _num(chip_ratio), "activePayboxLinkId": active_paybox_link_id,
        "activeBitLinkId": active_bit_link_id,
        "settlementDefault": settlement_default,
        "updatedAt": updated_at.isoformat() if updated_at else None,
        "lastParticipants": last_participants,
        "buyinAmounts": buyin_amounts,
        "buyinAllowOther": buyin_allow_other is not False,
        "createdAt": created_at.isoformat() if created_at else None,
        "tournamentSettings": tournament_settings,
    }


# ---------- Who is calling, and which communities may they see ----------
# Every /api/v2 request carries the device's own id (X-Client-Id, the same id the login
# flow registers in trusted_devices). From it we derive every id this person is known by:
# the device id itself, the account's canonical playerId (once logged in), and the roster
# entries they've claimed (myPlayers, from the account and from this device's identity).
# A community is visible to its creator, to anyone on its roster linked to one of those
# ids, and to a super admin. An invite link (X-Invite-Game / X-Invite-Community, taken
# from the page URL) additionally exposes just that one community, so a brand-new player
# can open it and join.
def _json_or_empty(text):
    try:
        value = json.loads(text) if text else {}
        return value if isinstance(value, dict) else {}
    except ValueError:
        return {}


# Identity lookups cached briefly per device id - every refresh tick fires several /api/v2
# GETs from the same phone, and the identity behind them doesn't change second to second.
_caller_cache = {}
_caller_cache_lock = threading.Lock()
_CALLER_CACHE_SECONDS = 10


# ---------- Public ids ----------
# A device's id (X-Client-Id) is its credential: whoever sends it acts as that device. A
# person's id - a club's/table's createdBy, a club player's clientId, an account's playerId -
# is very often that same string (the id of the device they first used), so sending those
# to other people handed out working credentials. Everything the server sends now carries
# a stand-in instead: an HMAC of the id, the same for the same id everywhere (so the
# client's "is this me / the same person" comparisons work unchanged), and impossible to
# turn back into the id. Short ids (a club player's own row id, 8 characters) are already
# public - seats and buy-ins name them - and pass through as they are; device ids are
# 24-36 characters. What a client sends back is translated to the real id when it is one
# of the caller's own (see _own_id); a stand-in for anyone else's id is never stored.
_PUB_PREFIX = "u~"
_PUB_KEY = hashlib.sha256(
    ("public-ids:" + (os.environ.get("PUBLIC_ID_SECRET") or DATABASE_URL)).encode("utf-8")
).digest()


def _pub(value):
    if not isinstance(value, str) or len(value) < 20 or value.startswith(_PUB_PREFIX):
        return value
    return _PUB_PREFIX + hmac.new(_PUB_KEY, value.encode("utf-8"), hashlib.sha256).hexdigest()[:24]


def _own_id(caller, value):
    """The real id behind `value` when it is one of the caller's own ids (as is, or its
    public stand-in), else None."""
    if not isinstance(value, str) or not value:
        return None
    for own in caller["ids"]:
        if value == own or value == _pub(own):
            return own
    return None


def _caller_for(client_id):
    """The identity of the device `client_id` (the auth endpoints take it in the body)."""
    client_id = (client_id or "").strip()[:128]
    if client_id.startswith(_PUB_PREFIX):
        client_id = ""
    return {**_load_caller_identity(client_id), "invite_game": "", "invite_community": ""}


def _caller():
    client_id = request.headers.get("X-Client-Id", "").strip()[:128]
    if client_id.startswith(_PUB_PREFIX):
        # A stand-in is never a device's id - don't let one pose as a person's.
        client_id = ""
    invite = {
        "invite_game": request.headers.get("X-Invite-Game", "").strip()[:64],
        "invite_community": request.headers.get("X-Invite-Community", "").strip()[:64],
    }
    now = time.time()
    with _caller_cache_lock:
        hit = _caller_cache.get(client_id)
    if hit and now - hit[0] < _CALLER_CACHE_SECONDS:
        return {**hit[1], **invite}
    ident = _load_caller_identity(client_id)
    with _caller_cache_lock:
        if len(_caller_cache) > 5000:
            _caller_cache.clear()
        _caller_cache[client_id] = (now, ident)
    return {**ident, **invite}


def _forget_caller(client_id):
    # Called right after a device logs in: its cached identity (from before, when it was
    # still anonymous) would otherwise hide the person's clubs for up to
    # _CALLER_CACHE_SECONDS after the login.
    with _caller_cache_lock:
        _caller_cache.pop(client_id, None)


def _load_caller_identity(client_id):
    ids, roster_ids, is_super = set(), set(), False
    device_ids = [client_id] if client_id else []
    if client_id:
        ids.add(client_id)
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT email FROM trusted_devices WHERE client_id = %s", (client_id,))
                row = cur.fetchone()
                account = {}
                if row:
                    # Every device of this account - a join approved on one of them is
                    # the account's (see _rights).
                    cur.execute("SELECT client_id FROM trusted_devices WHERE email = %s", (row[0],))
                    device_ids = list({client_id, *(r[0] for r in cur.fetchall())})
                    cur.execute("SELECT data FROM accounts WHERE email = %s", (row[0],))
                    arow = cur.fetchone()
                    account = _json_or_empty(arow[0]) if arow else {}
                    if row[0] == SUPER_ADMIN_EMAIL and SUPER_ADMIN_EMAIL:
                        is_super = True
                cur.execute("SELECT data FROM identities WHERE client_id = %s", (client_id,))
                irow = cur.fetchone()
                identity = _json_or_empty(irow[0]) if irow else {}
            conn.commit()
        if account.get("role") == "superAdmin":
            is_super = True
        for src in (account, identity):
            if isinstance(src.get("playerId"), str):
                ids.add(src["playerId"])
            if src is identity and isinstance(src.get("id"), str):
                ids.add(src["id"])
            my_players = src.get("myPlayers")
            if isinstance(my_players, dict):
                roster_ids.update(v for v in my_players.values() if isinstance(v, str))
    name = (account.get("name") if client_id else None) or (identity.get("name") if client_id else None)
    return {"client_id": client_id, "ids": list(ids), "roster_ids": list(roster_ids), "is_super": is_super,
            "name": name if isinstance(name, str) else None, "device_ids": device_ids}


def _visible_community_ids(cur, caller):
    """Set of community ids this caller may see, or None meaning "all" (super admin)."""
    if caller["is_super"]:
        return None
    visible = set()
    if caller["ids"] or caller["roster_ids"]:
        cur.execute(
            "SELECT c.id FROM communities c WHERE c.created_by = ANY(%s) OR EXISTS ("
            "  SELECT 1 FROM roster_players r WHERE r.community_id = c.id "
            "  AND (r.client_id = ANY(%s) OR r.id = ANY(%s)))",
            (caller["ids"], caller["ids"], caller["roster_ids"]),
        )
        visible.update(r[0] for r in cur.fetchall())
    if caller["invite_game"]:
        cur.execute("SELECT community_id FROM games WHERE id = %s", (caller["invite_game"],))
        row = cur.fetchone()
        if row:
            visible.add(row[0])
    if caller["invite_community"]:
        visible.add(caller["invite_community"])
    return visible


def _can_see_community(cur, caller, community_id):
    visible = _visible_community_ids(cur, caller)
    return visible is None or community_id in visible


# ---------- Rights (server-side enforcement) ----------
# The same rules the client uses to show/hide buttons (isCommunityAdmin, isTableAdmin,
# "my own player"), checked here too - hiding a button stops nobody who sends the request
# directly. Identity is by id only (see _load_caller_identity), never by display name -
# except a table from before games.created_by existed, whose creator is only known by name.
# (see _rights) - the club players (alias r) that are the caller's: linked to one of their
# ids, or approved for one of their account's devices (_APPROVED_SQL), or - in myPlayers -
# nobody else's yet (unlinked, or linked only to its own id: a pre-registered player).
_APPROVED_SQL = (
    "EXISTS (SELECT 1 FROM join_requests j JOIN roster_players a "
    "  ON a.id = j.player_id AND a.community_id = j.community_id "
    "  WHERE j.status = 'approved' AND j.client_id = ANY(%s) "
    "  AND ((a.id = r.id AND a.community_id = r.community_id) OR a.client_id = r.client_id))"
)
_MY_ROWS_SQL = (
    "(r.client_id = ANY(%s) OR (r.id = ANY(%s) AND ("
    "  r.client_id IS NULL OR r.client_id = r.id OR " + _APPROVED_SQL + ")))"
)


def _my_rows_params(caller):
    return (caller["ids"], caller["roster_ids"], caller.get("device_ids") or [])


# Who may do what in a club barely ever changes mid-night, yet every save looked it up again
# (4-5 queries) - kept for a few seconds, and dropped the moment any club-level save happens.
_RIGHTS_TTL = 20
_rights_cache = {}
_rights_cache_lock = threading.Lock()


def _rights(cur, caller, community_id, game_id=None):
    key = (tuple(sorted(caller["ids"])), tuple(sorted(caller.get("device_ids") or [])), tuple(sorted(caller.get("roster_ids") or [])),
           bool(caller["is_super"]), caller.get("name"), caller.get("invite_game"), caller.get("invite_community"), community_id, game_id)
    now = time.time()
    with _rights_cache_lock:
        hit = _rights_cache.get(key)
    if hit and hit[0] == _club_ver() and now - hit[1] < _RIGHTS_TTL:
        r = hit[2]
        return {**r, "my_players": set(r["my_players"])}
    r = _rights_uncached(cur, caller, community_id, game_id)
    with _rights_cache_lock:
        if len(_rights_cache) > 5000:
            _rights_cache.clear()
        _rights_cache[key] = (_club_ver(), now, {**r, "my_players": set(r["my_players"])})
    return r


def _rights_uncached(cur, caller, community_id, game_id=None):
    r = {"member": False, "community_admin": False, "table_admin": False, "my_players": set()}
    if not community_id:
        return r
    r["member"] = _can_see_community(cur, caller, community_id)
    # A club player is the caller's when it's linked to one of their ids, or when their
    # device/account has it in myPlayers AND may have it: nobody else's yet (unlinked, or
    # linked only to its own id - a pre-registered player), or approved for one of this
    # account's devices by a join request (that player, or the same person's player in
    # another club). myPlayers is written by the device itself, so it alone proves nothing.
    # Admin rights come only from a player that's really the caller's (linked, or approved) -
    # an unlinked player anyone may take as theirs carries no club-admin flag with it.
    cur.execute(
        "SELECT r.id, r.client_id, r.is_admin AND (r.client_id = ANY(%s) OR " + _APPROVED_SQL + ") "
        "FROM roster_players r WHERE r.community_id = %s AND " + _MY_ROWS_SQL,
        (caller["ids"], caller.get("device_ids") or [], community_id, *_my_rows_params(caller)),
    )
    rows = cur.fetchall()
    r["my_players"] = {row[0] for row in rows}
    my_ids = set(caller["ids"]) | {row[1] for row in rows if row[1]}
    cur.execute("SELECT created_by FROM communities WHERE id = %s", (community_id,))
    crow = cur.fetchone()
    r["community_admin"] = bool(
        caller["is_super"] or (crow and crow[0] and crow[0] in my_ids) or any(row[2] for row in rows)
    )
    r["table_admin"] = r["community_admin"]
    if game_id and not r["table_admin"]:
        cur.execute("SELECT created_by, created_by_name FROM games WHERE id = %s", (game_id,))
        grow = cur.fetchone()
        if grow:
            if grow[0]:
                r["table_admin"] = grow[0] in my_ids
            else:
                r["table_admin"] = bool(caller.get("name") and caller["name"] == grow[1])
    return r


_game_club = {}   # a night never moves to another club


def _game_community(cur, game_id):
    if game_id in _game_club:
        return _game_club[game_id]
    cur.execute("SELECT community_id FROM games WHERE id = %s", (game_id,))
    row = cur.fetchone()
    if row:
        if len(_game_club) > 20000:
            _game_club.clear()
        _game_club[game_id] = row[0]
    return row[0] if row else None


def _forbidden():
    return jsonify({"error": "forbidden"}), 403


def _guard(community_id=None, game_id=None, need="member", players=None):
    """None when the caller may go ahead, else a 403 response.

    need: "member" (can see the club - which an invite link also grants, so a new player
    can join), "community_admin" or "table_admin". players: for "admin or the player
    themself" actions - also allowed when every one of these player ids is the caller's.
    An unknown game/club passes through so the endpoint itself answers 404.
    """
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            if game_id and not community_id:
                community_id = _game_community(cur, game_id)
            if not community_id:
                _done_reading(conn)
                return None
            r = _rights(cur, caller, community_id, game_id)
        _done_reading(conn)
    if not r["member"]:
        return _forbidden()
    ok = need == "member" or r.get(need) or (players and all(pid in r["my_players"] for pid in players))
    if not ok:
        return _forbidden()
    if game_id and _locked_write(game_id):
        return jsonify({"error": "locked", "locked": True}), 423
    return None


# Writes a locked night still takes: marking transfers paid (player / PayBox payments), the
# night's activity log, and the lock itself.
_LOCK_EXEMPT = ("/player-payments", "/paybox-payments", "/payments/", "/events", "/lock")


def _locked_write(game_id):
    """True when this request would change a locked (finished) night - see _game_locked."""
    if request.method not in ("POST", "PUT", "PATCH", "DELETE") or any(s in request.path for s in _LOCK_EXEMPT):
        return False
    with get_db() as conn:
        with conn.cursor() as cur:
            locked = _game_locked(cur, game_id)
        _done_reading(conn)
    return locked


def _game_locked(cur, game_id):
    """A finished night is locked: closed and not unlocked by a club admin - a cash night once
    its pot balances (an unbalanced one still needs its pot fixed), a tournament once closed."""
    cur.execute(
        "SELECT closed, unlocked, game_type, "
        "(SELECT COALESCE(SUM(amount), 0) FROM buyins WHERE game_id = games.id), "
        "(SELECT COALESCE(SUM(amount), 0) FROM cashouts WHERE game_id = games.id) "
        "FROM games WHERE id = %s",
        (game_id,),
    )
    row = cur.fetchone()
    if not row or not row[0] or row[1]:
        return False
    # a statistics night is closed only by locking it by hand
    if (row[2] or "cash") in ("tournament", "stats"):
        return True
    # final only once everyone who bought in has cashed out (and the pot balances)
    cur.execute("SELECT 1 FROM buyins b WHERE b.game_id = %s AND NOT EXISTS "
                "(SELECT 1 FROM cashouts c WHERE c.game_id = b.game_id AND c.player_id = b.player_id) LIMIT 1", (game_id,))
    if cur.fetchone():
        return False
    return abs(float(row[4]) - float(row[3])) <= 5


def _game_treasurer(game_id):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT treasurer_id FROM games WHERE id = %s", (game_id,))
            row = cur.fetchone()
        conn.commit()
    return row[0] if row else None


def _money_denied(game_id, self_players=None, entry_for=None):
    """None when the caller may touch this night's money, else a 403 response.

    No treasurer tonight: None (the endpoint's own _guard decides, as before). With a
    treasurer, only that player (not even the super admin) - except: a player ending their own
    night (self_players: the cash-out's player is the caller's), and a player's very first
    buy-in, their entry, which comes with sitting down (entry_for: by that player, or a
    table admin seating them)."""
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT community_id, treasurer_id FROM games WHERE id = %s", (game_id,))
            row = cur.fetchone()
            if not row or not row[1]:
                _done_reading(conn)
                return None
            community_id, treasurer = row
            r = _rights(cur, caller, community_id, game_id)
            entry_ok = False
            if entry_for and (entry_for in r["my_players"] or r["table_admin"]):
                cur.execute("SELECT 1 FROM buyins WHERE game_id = %s AND player_id = %s LIMIT 1", (game_id, entry_for))
                entry_ok = cur.fetchone() is None
        _done_reading(conn)
    if treasurer in r["my_players"] or entry_ok:   # nobody bypasses a treasurer, the super admin included
        return None
    if self_players and all(pid in r["my_players"] for pid in self_players):
        return None
    return _forbidden()


def _roster_patch_denied(community_id, player_id, body):
    # isAdmin: a community admin's toggle. clientId (linking a row to a person): a
    # community admin; or the caller linking a row to themself, when that row isn't
    # already someone else's (a pre-registered row, linked to its own id, isn't anyone's
    # yet); or a table admin's pre-registered guest, whose new unlinked row is linked to its
    # own id (pre-registered with an email by an earlier version of the "add player" form).
    if "isAdmin" in body or "photo" in body:
        denied = _guard(community_id=community_id, need="community_admin")
        if denied:
            return denied
    if "clientId" in body:
        denied = _guard(community_id=community_id)
        if denied:
            return denied
        caller = _caller()
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT client_id FROM roster_players WHERE id = %s AND community_id = %s",
                            (player_id, community_id))
                row = cur.fetchone()
                r = _rights(cur, caller, community_id)
            conn.commit()
        current = row[0] if row else None
        new = body.get("clientId")
        if r["community_admin"] or not row:
            return None
        if new in caller["ids"] and (not current or current in caller["ids"]):
            return None
        if not current and new == player_id:
            return None
        # A player someone added to the club (pre-registered: linked to its own id, no
        # device yet) is taken by the first device that joins under that name.
        if new in caller["ids"] and current == player_id:
            return None
        return _forbidden()
    return None


def _seat_occupant(game_id, seat_index):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT seats -> %s FROM games WHERE id = %s", (seat_index, game_id))
            row = cur.fetchone()
        conn.commit()
    return row[0] if row and isinstance(row[0], str) else None


@app.route("/api/v2/communities", methods=["GET"])
def v2_list_communities():
    # Batches chip_values/paybox_links/roster_players across EVERY community into one query
    # each (WHERE community_id = ANY(...)), then groups the rows in Python by community_id -
    # 4 round trips total regardless of community count. The previous version issued those
    # same 3 queries separately FOR EACH community in a loop (1 + 3*N round trips) - fine
    # with a couple of communities, but each round trip pays the full network latency to the
    # DB, so this was the main reason a normal page load/refresh took several seconds
    # (measured live: ~10 sequential round trips for just 3 communities).
    caller = _caller()
    # "?ver=<what I have>": nothing changed since (same clubs version, same asker) -> just say so
    # (in the body: Render's edge strips ETag headers - see get_state_hash)
    asked = request.args.get("ver")
    ver = None
    if asked is not None:
        who = hashlib.sha256(json.dumps([sorted(caller["ids"]), sorted(caller.get("roster_ids") or []), caller["is_super"],
                                         caller.get("invite_game"), caller.get("invite_community")]).encode()).hexdigest()[:10]
        ver = f"{_club_ver()}.{who}"
        if asked == ver:
            return jsonify({"ver": ver, "notModified": True})
    with get_db() as conn:
        with conn.cursor() as cur:
            visible = _visible_community_ids(cur, caller)
            cur.execute(
                "SELECT id, name, created_by, created_by_name, chip_ratio, active_paybox_link_id, "
                "settlement_default, updated_at, last_participants, buyin_amounts, active_bit_link_id, "
                "created_at, tournament_settings, buyin_allow_other, chip_set_active, chip_set_alt FROM communities ORDER BY name"
            )
            communities = [_row_to_community(r) for r in cur.fetchall()]
            if visible is not None:
                communities = [c for c in communities if c["id"] in visible]
            ids = [c["id"] for c in communities]
            for c in communities:
                c["chipValues"] = []
                c["payboxLinks"] = []
                c["bitLinks"] = []
                c["roster"] = []

            if ids:
                by_id = {c["id"]: c for c in communities}

                cur.execute(
                    "SELECT community_id, id, image, value FROM chip_values "
                    "WHERE community_id = ANY(%s) ORDER BY sort_order",
                    (ids,),
                )
                for community_id, cv_id, image, value in cur.fetchall():
                    by_id[community_id]["chipValues"].append({"id": cv_id, "image": image, "value": _num(value)})

                cur.execute(
                    "SELECT community_id, id, name, link FROM paybox_links WHERE community_id = ANY(%s)",
                    (ids,),
                )
                for community_id, link_id, name, link in cur.fetchall():
                    by_id[community_id]["payboxLinks"].append({"id": link_id, "name": name, "link": link})

                cur.execute(
                    "SELECT community_id, id, name, link FROM bit_links WHERE community_id = ANY(%s)",
                    (ids,),
                )
                for community_id, link_id, name, link in cur.fetchall():
                    by_id[community_id]["bitLinks"].append({"id": link_id, "name": name, "link": link})

                cur.execute(
                    "SELECT community_id, id, name, client_id, is_admin, gender, photo FROM roster_players WHERE community_id = ANY(%s)",
                    (ids,),
                )
                for community_id, pid, pname, client_id, is_admin, gender, rphoto in cur.fetchall():
                    entry = {"id": pid, "name": pname, "gender": gender or "male"}
                    if client_id:
                        entry["clientId"] = _pub(client_id)
                    if is_admin:
                        entry["isAdmin"] = True
                    if rphoto:
                        entry["photo"] = rphoto
                    by_id[community_id]["roster"].append(entry)
        conn.commit()
    if ver is not None:
        return jsonify({"ver": ver, "communities": communities})
    return jsonify(communities)


@app.route("/api/v2/game-summaries", methods=["GET"])
def v2_list_all_game_summaries():
    # Every game's summary row in ONE query - the periodic refresh used to call the
    # per-community endpoint below once per community, every 6 seconds, on every phone
    # (N+1 requests per tick). Same row shape as that endpoint. Only games of communities
    # this caller may see (see _visible_community_ids).
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            visible = _visible_community_ids(cur, caller)
            cur.execute(
                "SELECT id, community_id, name, date, created_by_name, closed, updated_at, created_by, created_at, "
                + _TREASURER_NAME_SQL + ", game_type, tournament_settings" + _REG_COUNTS_SQL + " FROM games ORDER BY date DESC"
            )
            games = [_row_to_game_summary(r) for r in cur.fetchall()]
            if visible is not None:
                games = [g for g in games if g["communityId"] in visible]
        conn.commit()
    return jsonify(games)


@app.route("/api/v2/communities/<community_id>/games", methods=["GET"])
def v2_list_games(community_id):
    # Summaries only (no buyins/cashouts) - matches the games-list view, which never
    # needs a game's full detail, only enough to render one row per game.
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            if not _can_see_community(cur, caller, community_id):
                return jsonify({"error": "not found"}), 404
            cur.execute(
                "SELECT id, community_id, name, date, created_by_name, closed, updated_at, created_by, created_at, "
                + _TREASURER_NAME_SQL + ", game_type, tournament_settings" + _REG_COUNTS_SQL + " FROM games WHERE community_id = %s ORDER BY date DESC",
                (community_id,),
            )
            games = [_row_to_game_summary(r) for r in cur.fetchall()]
        conn.commit()
    return jsonify(games)


_GAME_BASE_COLUMNS = (
    "SELECT id, community_id, name, date, created_by_name, closed, seats, live_chips, updated_at, created_by, created_at, "
    "treasurer_id, game_type, tournament_settings, tournament_state, tournament_results, unlocked FROM games"
)


def _ms(ts):
    return int(ts.timestamp() * 1000) if ts else None


def _games_full(cur, base_rows):
    """Full detail for these games (rows from _GAME_BASE_COLUMNS), each child table read
    ONCE for all of them (game_id = ANY) - 7 queries whatever the number of games, instead
    of 7 per game.

    The client skips re-fetching a game whose updatedAt (returned cheaply by the summary
    list) hasn't moved - that only works because EVERY write that changes what this
    returns also bumps games.updated_at, even ones (buyins, cashouts, payments, events)
    that don't otherwise touch the games row at all."""
    games = {}
    for (gid, community_id, name, date, created_by_name, closed, seats, live_chips, updated_at, created_by, created_at,
         treasurer_id, game_type, tournament_settings, tournament_state, tournament_results, unlocked) in base_rows:
        games[gid] = {
            "id": gid, "communityId": community_id, "name": name,
            "date": date.isoformat() if date else None,
            "createdByName": created_by_name, "createdBy": _pub(created_by), "closed": closed,
            "treasurerId": treasurer_id,
            "gameType": game_type or "cash", "tournamentSettings": tournament_settings,
            "tournamentState": tournament_state, "tournamentResults": tournament_results,
            "unlocked": bool(unlocked),
            "serverNow": int(time.time() * 1000),
            "updatedAt": updated_at.isoformat() if updated_at else None,
            "createdAt": created_at.isoformat() if created_at else None,
            "seats": seats, "liveChips": live_chips,
            "players": [], "buyins": [], "cashouts": {},
            "payboxPayments": [], "playerPayments": [], "events": [], "registrations": [],
        }
    ids = list(games)
    if not ids:
        return []
    cur.execute("SELECT game_id, player_id, name, gender FROM game_players WHERE game_id = ANY(%s)", (ids,))
    for gid, pid, pname, gender in cur.fetchall():
        games[gid]["players"].append({"id": pid, "name": pname, **({"gender": gender} if gender else {})})
    cur.execute("SELECT game_id, id, player_id, amount, ts, actor_name FROM buyins WHERE game_id = ANY(%s) ORDER BY ts", (ids,))
    for gid, bid, pid, amount, ts, actor_name in cur.fetchall():
        games[gid]["buyins"].append({"id": bid, "playerId": pid, "amount": _num(amount), "ts": _ms(ts), "actorName": actor_name})
    cur.execute("SELECT game_id, player_id, amount, ts, arranged_with, chip_counts FROM cashouts WHERE game_id = ANY(%s)", (ids,))
    for gid, pid, amount, ts, arranged_with, chip_counts in cur.fetchall():
        games[gid]["cashouts"][pid] = {"amount": _num(amount), "ts": _ms(ts), "arrangedWith": arranged_with or [], **({"chipCounts": chip_counts} if chip_counts else {})}
    cur.execute("SELECT game_id, id, player_id, amount, ts FROM paybox_payments WHERE game_id = ANY(%s) ORDER BY ts", (ids,))
    for gid, pay_id, pid, amount, ts in cur.fetchall():
        games[gid]["payboxPayments"].append({"id": pay_id, "playerId": pid, "amount": _num(amount), "ts": _ms(ts)})
    cur.execute(
        "SELECT game_id, id, from_player_id, to_player_id, amount, ts, app, confirmed FROM player_payments WHERE game_id = ANY(%s) ORDER BY ts",
        (ids,),
    )
    for gid, pay_id, from_pid, to_pid, amount, ts, app_name, confirmed in cur.fetchall():
        games[gid]["playerPayments"].append(
            {"id": pay_id, "fromPlayerId": from_pid, "toPlayerId": to_pid, "amount": _num(amount), "ts": _ms(ts),
             "app": app_name, "confirmed": bool(confirmed)}
        )
    cur.execute(
        "SELECT game_id, id, ts, type, player_id, actor_name, amount FROM game_events WHERE game_id = ANY(%s) ORDER BY ts",
        (ids,),
    )
    for gid, ev_id, ts, ev_type, pid, actor_name, amount in cur.fetchall():
        games[gid]["events"].append({
            "id": ev_id, "ts": _ms(ts), "type": ev_type, "playerId": pid, "actorName": actor_name,
            "amount": _num(amount) if amount is not None else None,
        })
    # is_new: never played another night in this club (the admin's "חדש" tag)
    cur.execute(
        "SELECT r.game_id, r.player_id, r.name, r.status, r.requested_at, r.approved_at, NOT EXISTS ("
        "  SELECT 1 FROM game_players gp JOIN games g2 ON g2.id = gp.game_id"
        "  WHERE gp.player_id = r.player_id AND gp.game_id <> r.game_id AND g2.community_id = g.community_id"
        "), r.busted_at, r.bust_level, r.chips, r.chips_key, r.chips_level, r.pending_action "
        "FROM tournament_registrations r JOIN games g ON g.id = r.game_id "
        "WHERE r.game_id = ANY(%s) ORDER BY r.requested_at",
        (ids,),
    )
    for (gid, pid, pname, status, requested_at, approved_at, is_new,
         busted_at, bust_level, chips, chips_key, chips_level, pending_action) in cur.fetchall():
        reg = {
            "playerId": pid, "name": pname, "status": status, "isNew": bool(is_new),
            "requestedAt": _ms(requested_at), "approvedAt": _ms(approved_at),
            "bustedAt": _ms(busted_at), "bustLevel": bust_level,
            "chips": _num(chips) if chips is not None else None, "chipsKey": chips_key, "chipsLevel": chips_level,
            "pendingAction": pending_action, "rebuys": [], "addOnAt": None,
        }
        # re-buys and the add-on, from the night's buyins
        for b in games[gid]["buyins"]:
            if b["playerId"] == pid and str(b["id"]).startswith(f"rb:{gid}:"):
                reg["rebuys"].append(b["ts"])
            if b["id"] == f"ao:{gid}:{pid}":
                reg["addOnAt"] = b["ts"]
        games[gid]["registrations"].append(reg)
    return list(games.values())


@app.route("/api/v2/games/<game_id>", methods=["GET"])
def v2_get_game(game_id):
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(_GAME_BASE_COLUMNS + " WHERE id = %s", (game_id,))
            row = cur.fetchone()
            if not row or not _can_see_community(cur, caller, row[1]):
                conn.commit()
                return jsonify({"error": "not found"}), 404
            game = _games_full(cur, [row])[0]
        conn.commit()
    return jsonify(game)


@app.route("/api/v2/games-full", methods=["GET"])
def v2_get_games_full():
    # Many games' full detail in one request (?ids=a,b,c; no ids = every game the caller
    # may see) - the app used to open with one request per game ever played.
    caller = _caller()
    ids = [i for i in (request.args.get("ids") or "").split(",") if _valid_id(i)][:500]
    with get_db() as conn:
        with conn.cursor() as cur:
            visible = _visible_community_ids(cur, caller)
            if ids:
                cur.execute(_GAME_BASE_COLUMNS + " WHERE id = ANY(%s)", (ids,))
            else:
                cur.execute(_GAME_BASE_COLUMNS)
            rows = [r for r in cur.fetchall() if visible is None or r[1] in visible]
            games = _games_full(cur, rows)
        conn.commit()
    return jsonify(games)


@app.route("/api/v2/games/<game_id>/summary", methods=["GET"])
def v2_get_game_summary(game_id):
    caller = _caller()
    # Cheap counterpart to v2_get_game above, for a closed-and-settled game (see the
    # client's shouldShowGameResults) - a results screen only ever needs each player's
    # TOTAL buy-in (not every individual buy-in row with its own timestamp - the detailed
    # history view is already hidden once cashed out anyway), the cashouts themselves, and
    # the payment records that back the "mark as paid" checkboxes. Skips the buyins table's
    # per-row detail (aggregated server-side instead) and game_events entirely - the two
    # most unbounded parts of v2_get_game's payload, the ones that would otherwise keep
    # growing with every rebuy a community has ever logged.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, community_id, name, date, created_by_name, closed, updated_at, created_by, created_at, unlocked "
                "FROM games WHERE id = %s",
                (game_id,),
            )
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "not found"}), 404
            gid, community_id, name, date, created_by_name, closed, updated_at, created_by, created_at, unlocked = row
            if not _can_see_community(cur, caller, community_id):
                return jsonify({"error": "not found"}), 404

            cur.execute("SELECT player_id, name, gender FROM game_players WHERE game_id = %s", (gid,))
            players = [{"id": r[0], "name": r[1], **({"gender": r[2]} if r[2] else {})} for r in cur.fetchall()]

            cur.execute(
                "SELECT player_id, SUM(amount) FROM buyins WHERE game_id = %s GROUP BY player_id", (gid,)
            )
            buyin_totals = [{"playerId": r[0], "amount": _num(r[1])} for r in cur.fetchall()]

            cur.execute("SELECT player_id, amount, ts, arranged_with, chip_counts FROM cashouts WHERE game_id = %s", (gid,))
            cashouts = {}
            for player_id, amount, ts, arranged_with, chip_counts in cur.fetchall():
                cashouts[player_id] = {
                    "amount": _num(amount),
                    "ts": int(ts.timestamp() * 1000) if ts else None,
                    "arrangedWith": arranged_with or [],
                    **({"chipCounts": chip_counts} if chip_counts else {}),
                }

            cur.execute(
                "SELECT id, player_id, amount, ts FROM paybox_payments WHERE game_id = %s ORDER BY ts", (gid,)
            )
            paybox_payments = [
                {"id": r[0], "playerId": r[1], "amount": _num(r[2]), "ts": int(r[3].timestamp() * 1000) if r[3] else None}
                for r in cur.fetchall()
            ]

            cur.execute(
                "SELECT id, from_player_id, to_player_id, amount, ts, app, confirmed FROM player_payments "
                "WHERE game_id = %s ORDER BY ts",
                (gid,),
            )
            player_payments = [
                {
                    "id": r[0], "fromPlayerId": r[1], "toPlayerId": r[2], "amount": _num(r[3]),
                    "ts": int(r[4].timestamp() * 1000) if r[4] else None,
                    "app": r[5], "confirmed": bool(r[6]),
                }
                for r in cur.fetchall()
            ]
            # When the night was last closed: transfers recorded before it are final on the results screen.
            cur.execute("SELECT MAX(ts) FROM game_events WHERE game_id = %s AND type = 'night_closed'", (gid,))
            _ct = cur.fetchone()
            closed_at = int(_ct[0].timestamp() * 1000) if _ct and _ct[0] else None
        conn.commit()

    return jsonify({
        "id": gid, "communityId": community_id, "name": name,
        "date": date.isoformat() if date else None,
        "createdByName": created_by_name, "createdBy": _pub(created_by), "closed": closed,
        "unlocked": bool(unlocked),
        "updatedAt": updated_at.isoformat() if updated_at else None,
        "createdAt": created_at.isoformat() if created_at else None,
        "players": players, "buyinTotals": buyin_totals, "cashouts": cashouts,
        "payboxPayments": paybox_payments, "playerPayments": player_payments, "closedAt": closed_at,
    })


@app.route("/api/v2/games/<game_id>/players/<player_id>/history", methods=["GET"])
def v2_get_player_night(game_id, player_id):
    caller = _caller()
    # One player's own night, for the results screen's per-player summary - the summary
    # load above only carries totals, so the individual buy-ins (with their times) and any
    # cancelled ones are fetched here on demand, for just this one player.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT community_id FROM games WHERE id = %s", (game_id,))
            row = cur.fetchone()
            if not row or not _can_see_community(cur, caller, row[0]):
                return jsonify({"error": "not found"}), 404
            cur.execute(
                "SELECT id, amount, ts, actor_name FROM buyins WHERE game_id = %s AND player_id = %s ORDER BY ts",
                (game_id, player_id),
            )
            buyins = [
                {"id": r[0], "amount": _num(r[1]), "ts": int(r[2].timestamp() * 1000) if r[2] else None, "actorName": r[3]}
                for r in cur.fetchall()
            ]
            cur.execute(
                "SELECT ts, actor_name, amount FROM game_events "
                "WHERE game_id = %s AND player_id = %s AND type = 'buyin_deleted' ORDER BY ts",
                (game_id, player_id),
            )
            deleted = [
                {"ts": int(r[0].timestamp() * 1000) if r[0] else None, "actorName": r[1],
                 "amount": _num(r[2]) if r[2] is not None else None}
                for r in cur.fetchall()
            ]
        conn.commit()
    return jsonify({"buyins": buyins, "deleted": deleted})


@app.route("/api/v2/games/<game_id>/events", methods=["POST"])
def v2_add_game_event(game_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    # Only for the action types that leave no other trace - see game_events' own comment
    # in _INIT_STATEMENTS. player_id is nullable (a whole-night event like
    # "night_declared_over" isn't about any one seat); amount is nullable too (only
    # buyin_deleted actually carries one).
    body = request.get_json(silent=True) or {}
    event_id, event_type = body.get("id"), body.get("type")
    if not event_id or not event_type:
        return jsonify({"error": "id and type required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO game_events (id, game_id, type, player_id, actor_name, amount) "
                "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (id) DO NOTHING",
                (event_id, game_id, event_type, body.get("playerId"), body.get("actorName"), body.get("amount")),
            )
            # Bumped on every write that changes what v2_get_game returns for this game -
            # see that endpoint's own comment on why this matters (the client skips
            # re-fetching a game's full detail when this hasn't moved since it last asked).
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True}), 201


@app.route("/api/v2/games/<game_id>/outcomes", methods=["GET"])
def v2_game_outcomes(game_id):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT player_id, outcome FROM player_outcomes WHERE game_id = %s",
                (game_id,),
            )
            outcomes = [{"playerId": r[0], "outcome": _num(r[1])} for r in cur.fetchall()]
        conn.commit()
    return jsonify(outcomes)


@app.route("/api/v2/communities/<community_id>/outcomes", methods=["GET"])
def v2_community_outcomes(community_id):
    # Per-player lifetime net across the whole community - the SQL equivalent of the
    # client's playerNetProfit(), computed by the DB instead of looping over every game's
    # JSON in JS.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT player_id, SUM(outcome) AS net, COUNT(*) AS games_played "
                "FROM player_outcomes WHERE community_id = %s GROUP BY player_id",
                (community_id,),
            )
            totals = [{"playerId": r[0], "net": _num(r[1]), "gamesPlayed": r[2]} for r in cur.fetchall()]
        conn.commit()
    return jsonify(totals)


# ---------- Phase 3: write endpoints for the community/roster feature area ----------
# Each write is scoped to a single community/row instead of the whole app-state blob, so
# unrelated concurrent edits (a different community, a different game) never contend.
# Structural changes (INSERT a new roster row, DELETE one) don't need a conflict token -
# two people adding different players, or one delete racing another, both resolve fine on
# their own. Field edits on the community row itself (name/chipRatio/chipValues/
# activePayboxLinkId) DO use one - the client echoes back the `updatedAt` it last saw
# (from a GET), and a mismatch (someone else edited first) returns 409 instead of quietly
# overwriting their change. This replaces mutateAndSave's whole-blob hash retry loop with
# a plain single-row optimistic-concurrency check, backed by a real DB constraint instead
# of hand-rolled JS retry logic.


@app.route("/api/v2/communities", methods=["POST"])
def v2_create_community():
    body = request.get_json(silent=True) or {}
    cid, name = body.get("id"), body.get("name")
    if not cid or not name:
        return jsonify({"error": "id and name required"}), 400
    created_by, created_by_name = body.get("createdBy"), body.get("createdByName")
    creator_player_id, creator_player_name = body.get("creatorPlayerId"), body.get("creatorPlayerName")
    # The creator is the caller - one of their own ids, else this device's id.
    created_by = _own_id(_caller(), created_by) or request.headers.get("X-Client-Id", "").strip()[:128] or None
    if created_by and created_by.startswith(_PUB_PREFIX):
        created_by = None
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO communities (id, name, created_by, created_by_name) VALUES (%s,%s,%s,%s) "
                "ON CONFLICT (id) DO NOTHING",
                (cid, name, created_by, created_by_name),
            )
            if creator_player_id:
                cur.execute(
                    "INSERT INTO roster_players (id, community_id, name, client_id) VALUES (%s,%s,%s,%s) "
                    "ON CONFLICT (id) DO NOTHING",
                    (creator_player_id, cid, creator_player_name, created_by),
                )
        conn.commit()
    return jsonify({"id": cid}), 201


@app.route("/api/v2/communities/<community_id>", methods=["PATCH"])
def v2_update_community(community_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    updated_at = body.get("updatedAt")
    if not updated_at:
        return jsonify({"error": "updatedAt required"}), 400
    if "name" in body and (not isinstance(body["name"], str) or not body["name"].strip()):
        return jsonify({"error": "name must be a non-empty string"}), 400
    if "chipRatio" in body and body["chipRatio"] is not None and not _valid_amount(body["chipRatio"]):
        return jsonify({"error": "chipRatio must be a positive number"}), 400
    if "settlementDefault" in body and body["settlementDefault"] not in ("direct", "paybox", "bit"):
        return jsonify({"error": "invalid settlementDefault"}), 400
    # Re-pointing who opened the club (e.g. a club from before accounts, saved under an old
    # device id) - super admin only.
    if "createdBy" in body:
        if not _caller().get("is_super"):
            return jsonify({"error": "only a super admin can change the club's creator"}), 403
        if not isinstance(body["createdBy"], str) or not body["createdBy"].strip() or len(body["createdBy"]) > 128:
            return jsonify({"error": "invalid createdBy"}), 400
        body["createdBy"] = _own_id(_caller(), body["createdBy"].strip()) or body["createdBy"]
        if body["createdBy"].startswith(_PUB_PREFIX):
            return jsonify({"error": "invalid createdBy"}), 400
    if "buyinAmounts" in body and body["buyinAmounts"] is not None:
        amounts = body["buyinAmounts"]
        if (not isinstance(amounts, list) or not amounts or len(amounts) > 10
                or not all(_valid_amount(a) for a in amounts)
                or any(amounts[i] <= amounts[i - 1] for i in range(1, len(amounts)))):
            return jsonify({"error": "buyinAmounts must be ascending positive numbers"}), 400
    if "buyinAllowOther" in body and not isinstance(body["buyinAllowOther"], bool):
        return jsonify({"error": "buyinAllowOther must be true or false"}), 400
    if "tournamentSettings" in body and body["tournamentSettings"] is not None:
        ts = body["tournamentSettings"]
        if not isinstance(ts, dict) or len(json.dumps(ts)) > 20000:
            return jsonify({"error": "tournamentSettings must be an object (up to 20KB)"}), 400
    fields, params = [], []
    if "name" in body:
        fields.append("name = %s"); params.append(body["name"])
    if "chipRatio" in body:
        fields.append("chip_ratio = %s"); params.append(body["chipRatio"])
    if "activePayboxLinkId" in body:
        fields.append("active_paybox_link_id = %s"); params.append(body["activePayboxLinkId"])
    if "activeBitLinkId" in body:
        fields.append("active_bit_link_id = %s"); params.append(body["activeBitLinkId"])
    if "settlementDefault" in body:
        fields.append("settlement_default = %s"); params.append(body["settlementDefault"])
    if "lastParticipants" in body:
        fields.append("last_participants = %s"); params.append(Json(body["lastParticipants"]))
    if "createdBy" in body:
        fields.append("created_by = %s"); params.append(body["createdBy"].strip())
        fields.append("created_by_name = %s"); params.append(str(body.get("createdByName") or "")[:80] or None)
    if "buyinAmounts" in body:
        fields.append("buyin_amounts = %s"); params.append(Json(body["buyinAmounts"]) if body["buyinAmounts"] is not None else None)
    if "buyinAllowOther" in body:
        fields.append("buyin_allow_other = %s"); params.append(body["buyinAllowOther"])
    if "tournamentSettings" in body:
        fields.append("tournament_settings = %s"); params.append(Json(body["tournamentSettings"]) if body["tournamentSettings"] is not None else None)
    if not fields:
        return jsonify({"error": "no fields to update"}), 400
    fields.append("updated_at = now()")
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE communities SET {', '.join(fields)} "
                "WHERE id = %s AND updated_at = %s::timestamptz RETURNING updated_at",
                (*params, community_id, updated_at),
            )
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"conflict": True}), 409
        conn.commit()
    return jsonify({"ok": True, "updatedAt": row[0].isoformat()})


@app.route("/api/v2/communities/<community_id>", methods=["DELETE"])
def v2_delete_community(community_id):
    # ON DELETE CASCADE on every community_id/game_id FK takes care of chip_values,
    # paybox_links, roster_players, games and everything under those games in one
    # statement - see schema.sql. Only the community's creator or a super admin may do
    # this - checked here, not just by hiding the button, since the request itself is
    # what deletes everything.
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT created_by FROM communities WHERE id = %s FOR UPDATE", (community_id,))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "not found"}), 404
            if not caller["is_super"] and row[0] not in caller["ids"]:
                return jsonify({"error": "only the community creator or a super admin can delete it"}), 403
            cur.execute("DELETE FROM communities WHERE id = %s", (community_id,))
            deleted = cur.rowcount
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/communities/<community_id>/duplicate", methods=["POST"])
def v2_duplicate_community(community_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    new_id, new_name = body.get("id"), body.get("name")
    if not new_id or not new_name:
        return jsonify({"error": "id and name required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT created_by, created_by_name, chip_ratio, buyin_amounts, buyin_allow_other FROM communities WHERE id = %s",
                (community_id,),
            )
            src = cur.fetchone()
            if not src:
                return jsonify({"error": "source community not found"}), 404
            created_by, created_by_name, chip_ratio, buyin_amounts, buyin_allow_other = src
            cur.execute(
                "INSERT INTO communities (id, name, created_by, created_by_name, chip_ratio, buyin_amounts, buyin_allow_other) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (new_id, new_name, created_by, created_by_name, chip_ratio, Json(buyin_amounts) if buyin_amounts is not None else None, buyin_allow_other),
            )
            cur.execute("UPDATE communities n SET chip_set_active = o.chip_set_active, chip_set_alt = o.chip_set_alt "
                        "FROM communities o WHERE n.id = %s AND o.id = %s", (new_id, community_id))

            cur.execute(
                "SELECT id, image, value, sort_order FROM chip_values WHERE community_id = %s", (community_id,)
            )
            for cv_id, image, value, sort_order in cur.fetchall():
                cur.execute(
                    "INSERT INTO chip_values (id, community_id, image, value, sort_order) VALUES (%s,%s,%s,%s,%s)",
                    (secrets.token_hex(4), new_id, image, value, sort_order),
                )

            cur.execute("SELECT id, name, link FROM paybox_links WHERE community_id = %s", (community_id,))
            paybox_id_map = {}
            for pl_id, pl_name, link in cur.fetchall():
                new_pl_id = secrets.token_hex(4)
                paybox_id_map[pl_id] = new_pl_id
                cur.execute(
                    "INSERT INTO paybox_links (id, community_id, name, link) VALUES (%s,%s,%s,%s)",
                    (new_pl_id, new_id, pl_name, link),
                )

            cur.execute("SELECT active_paybox_link_id FROM communities WHERE id = %s", (community_id,))
            old_active = cur.fetchone()[0]
            if old_active and old_active in paybox_id_map:
                cur.execute(
                    "UPDATE communities SET active_paybox_link_id = %s WHERE id = %s",
                    (paybox_id_map[old_active], new_id),
                )

            cur.execute("SELECT id, name, link FROM bit_links WHERE community_id = %s", (community_id,))
            bit_id_map = {}
            for bl_id, bl_name, link in cur.fetchall():
                new_bl_id = secrets.token_hex(4)
                bit_id_map[bl_id] = new_bl_id
                cur.execute(
                    "INSERT INTO bit_links (id, community_id, name, link) VALUES (%s,%s,%s,%s)",
                    (new_bl_id, new_id, bl_name, link),
                )

            cur.execute("SELECT active_bit_link_id FROM communities WHERE id = %s", (community_id,))
            old_bit_active = cur.fetchone()[0]
            if old_bit_active and old_bit_active in bit_id_map:
                cur.execute(
                    "UPDATE communities SET active_bit_link_id = %s WHERE id = %s",
                    (bit_id_map[old_bit_active], new_id),
                )

            cur.execute("SELECT id, name, client_id FROM roster_players WHERE community_id = %s", (community_id,))
            for p_id, p_name, client_id in cur.fetchall():
                cur.execute(
                    "INSERT INTO roster_players (id, community_id, name, client_id) VALUES (%s,%s,%s,%s)",
                    (secrets.token_hex(4), new_id, p_name, client_id),
                )
        conn.commit()
    return jsonify({"id": new_id}), 201


@app.route("/api/v2/communities/<community_id>/roster", methods=["POST"])
def v2_add_roster_player(community_id):
    denied = _guard(community_id=community_id)
    if denied:
        return denied
    # Unconditional insert, no duplicate-name check - matches the client's current
    # data-add-roster behavior exactly (confirmed during Phase 3 research).
    body = request.get_json(silent=True) or {}
    player_id, name = body.get("id"), body.get("name")
    if not player_id or not name:
        return jsonify({"error": "id and name required"}), 400
    gender = "female" if body.get("gender") == "female" else "male"
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO roster_players (id, community_id, name, gender) VALUES (%s,%s,%s,%s) "
                "ON CONFLICT (id) DO NOTHING",
                (player_id, community_id, name, gender),
            )
        conn.commit()
    return jsonify({"id": player_id, "name": name, "gender": gender}), 201


@app.route("/api/v2/communities/<community_id>/roster/<player_id>", methods=["PATCH"])
def v2_update_roster_player(community_id, player_id):
    # Added during Phase 7: linking an existing roster row to an account (clientId) after
    # the fact - the backfill path in autoSeatSelf/autoJoinViaInvite for a player who
    # self-identified before global-player linking existed. Structural (single row,
    # single field), so no conflict token needed, same reasoning as the rest of Phase 3.
    # isAdmin (the admin-screen feature) reuses this same endpoint rather than a new one -
    # same "single row, single field" shape, just a different field. Accepts either or
    # both fields present; the client always sends exactly one of them per call today.
    body = request.get_json(silent=True) or {}
    if "clientId" in body:
        # The client sends its own id as it knows it (the public stand-in) - store the real
        # one. Only one's own id, or the row's own id (a pre-registered player), may be set.
        new = body["clientId"]
        body["clientId"] = _own_id(_caller(), new) or (new if new == player_id else None)
        if not body["clientId"]:
            return _forbidden()
    denied = _roster_patch_denied(community_id, player_id, body)
    if denied:
        return denied
    sets, params = [], []
    if "clientId" in body:
        sets.append("client_id = %s")
        params.append(body["clientId"])
    if "isAdmin" in body:
        sets.append("is_admin = %s")
        params.append(bool(body["isAdmin"]))
    if "photo" in body:
        photo = body["photo"]
        if photo is not None and (not isinstance(photo, str) or len(photo) > 300):
            return jsonify({"error": "bad photo"}), 400
        sets.append("photo = %s")
        params.append(photo or None)
    if not sets:
        return jsonify({"error": "clientId, isAdmin or photo required"}), 400
    params.extend([player_id, community_id])
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE roster_players SET {', '.join(sets)} WHERE id = %s AND community_id = %s",
                params,
            )
            updated = cur.rowcount
        conn.commit()
    if not updated:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/communities/<community_id>/roster/<player_id>", methods=["DELETE"])
def v2_remove_roster_player(community_id, player_id):
    # A club admin (the super admin included) removes anyone; a player may remove only
    # their own row - leaving the club.
    denied = _guard(community_id=community_id, need="community_admin", players=[player_id])
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT client_id FROM roster_players WHERE id = %s AND community_id = %s",
                (player_id, community_id),
            )
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "not found"}), 404
            client_id = row[0]
            cur.execute("DELETE FROM roster_players WHERE id = %s AND community_id = %s", (player_id, community_id))
            if client_id:
                # Same orphan-cleanup the client does today: only drop global_players once
                # no roster entry anywhere still points at this account.
                cur.execute(
                    "DELETE FROM global_players WHERE client_id = %s "
                    "AND NOT EXISTS (SELECT 1 FROM roster_players WHERE client_id = %s)",
                    (client_id, client_id),
                )
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/players/<client_id>/name", methods=["PATCH"])
def v2_rename_player_everywhere(client_id):
    # Cross-community by design - a logged-in player's roster entries in every community
    # they've joined share one clientId and should all show the same name.
    # Only for one of the caller's own ids - this renames them in every club.
    if not _own_id(_caller(), client_id):
        return _forbidden()
    body = request.get_json(silent=True) or {}
    name = (body.get("name") or "").strip()
    if not name:
        return jsonify({"error": "name required"}), 400
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            # Every club player that's the caller's - linked to one of their ids, or one
            # their device was approved as (identity myPlayers) - not only rows linked to
            # this exact id.
            cur.execute(
                "SELECT r.id, r.community_id, r.name FROM roster_players r WHERE " + _MY_ROWS_SQL,
                _my_rows_params(caller),
            )
            mine = cur.fetchall()
            _rename_roster_rows(cur, mine, name)
        conn.commit()
    return jsonify({"ok": True, "updated": len(mine)})


def _rename_roster_rows(cur, rows, name):
    """rows: (player_id, community_id, old_name) - renames each club player, and the name
    each night saved for them too - past nights included - plus the nights they played as a
    one-off guest under the old name in that club, so results, the winners report and stats
    keep seeing one person."""
    for pid, community_id, old_name in rows:
        cur.execute("UPDATE roster_players SET name = %s WHERE id = %s AND community_id = %s",
                    (name, pid, community_id))
        cur.execute(
            "UPDATE game_players gp SET name = %s FROM games g "
            "WHERE gp.game_id = g.id AND g.community_id = %s AND ("
            "  gp.player_id = %s OR ("
            "    lower(btrim(gp.name)) = lower(btrim(%s)) "
            "    AND gp.player_id NOT IN (SELECT id FROM roster_players WHERE community_id = %s)"
            "  ))",
            (name, community_id, pid, old_name or "", community_id),
        )
        # the club's open nights show the new name on other phones too (they re-read a night
        # only when its updated_at moves)
        cur.execute("UPDATE games SET updated_at = now() WHERE community_id = %s AND NOT closed", (community_id,))


@app.route("/api/v2/communities/<community_id>/roster/<player_id>/name", methods=["PATCH"])
def v2_rename_roster_player(community_id, player_id):
    # Super admin: rename any club player - in this club and, when the row belongs to a
    # device/account, that same person's rows in their other clubs - every night included.
    if not _caller()["is_super"]:
        return _forbidden()
    name = ((request.get_json(silent=True) or {}).get("name") or "").strip()
    if not name:
        return jsonify({"error": "name required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT client_id FROM roster_players WHERE id = %s AND community_id = %s",
                        (player_id, community_id))
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"error": "not found"}), 404
            client_id = row[0]
            if client_id and client_id != player_id:
                cur.execute("SELECT id, community_id, name FROM roster_players WHERE client_id = %s", (client_id,))
            else:
                cur.execute("SELECT id, community_id, name FROM roster_players WHERE id = %s AND community_id = %s",
                            (player_id, community_id))
            rows = cur.fetchall()
            _rename_roster_rows(cur, rows, name)
        conn.commit()
    return jsonify({"ok": True, "updated": len(rows)})


@app.route("/api/v2/players/<client_id>/gender", methods=["PATCH"])
def v2_set_gender_everywhere(client_id):
    # Cross-community, same reasoning as the name endpoint just above - a real person's
    # gender doesn't vary by which community's roster row you're looking at. Used only to
    # pick the right verb gender in the table activity feed.
    # Only for one of the caller's own ids - this renames them in every club.
    client_id = _own_id(_caller(), client_id)
    if not client_id:
        return _forbidden()
    body = request.get_json(silent=True) or {}
    gender = "female" if body.get("gender") == "female" else "male"
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE roster_players SET gender = %s WHERE client_id = %s", (gender, client_id))
            updated = cur.rowcount
        conn.commit()
    return jsonify({"ok": True, "updated": updated})


@app.route("/api/v2/communities/<community_id>/chip-values", methods=["PUT"])
def v2_set_chip_values(community_id):
    # A club admin; or any club member while the club has no chips set up yet (the end-of-
    # night frame's "הגדר כאן" - setting them up the first time is open to everyone, changing
    # them after that stays the admins').
    denied = _guard(community_id=community_id, need="community_admin")
    if denied and _guard(community_id=community_id) is None:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM chip_values WHERE community_id = %s LIMIT 1", (community_id,))
                none_yet = cur.fetchone() is None
            conn.commit()
        if none_yet:
            denied = None
    if denied:
        return denied
    # Full replace, not incremental - matches the client's chipSetup save exactly (it
    # always sends the complete list, never a delta).
    body = request.get_json(silent=True) or {}
    values, chip_ratio, updated_at = body.get("chipValues"), body.get("chipRatio"), body.get("updatedAt")
    if values is None or not updated_at:
        return jsonify({"error": "chipValues and updatedAt required"}), 400
    if not isinstance(values, list) or len(values) > 50:
        return jsonify({"error": "chipValues must be a list"}), 400
    for cv in values:
        if not isinstance(cv, dict) or not _valid_id(cv.get("id")) or not _valid_amount(cv.get("value"), allow_zero=True):
            return jsonify({"error": "each chip value needs an id and a number >= 0"}), 400
    if chip_ratio is not None and not _valid_amount(chip_ratio):
        return jsonify({"error": "chipRatio must be a positive number"}), 400
    # the second set - only when the sender knows about it (else it's left as it is)
    active_set, alt = body.get("chipSetActive"), body.get("chipSetAlt")
    if active_set is not None:
        if active_set not in (1, 2):
            return jsonify({"error": "chipSetActive must be 1 or 2"}), 400
        if alt is not None:
            alt_values = alt.get("chipValues") if isinstance(alt, dict) else None
            if not isinstance(alt_values, list) or len(alt_values) > 50 or not all(
                    isinstance(cv, dict) and _valid_id(cv.get("id")) and _valid_amount(cv.get("value"), allow_zero=True)
                    for cv in alt_values) or (alt.get("chipRatio") is not None and not _valid_amount(alt.get("chipRatio"))):
                return jsonify({"error": "bad chipSetAlt"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE communities SET chip_ratio = %s, updated_at = now() "
                "WHERE id = %s AND updated_at = %s::timestamptz RETURNING updated_at",
                (chip_ratio, community_id, updated_at),
            )
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"conflict": True}), 409
            if active_set is not None:
                cur.execute("UPDATE communities SET chip_set_active = %s, chip_set_alt = %s WHERE id = %s",
                            (active_set, Json(alt) if alt is not None else None, community_id))
            cur.execute("DELETE FROM chip_values WHERE community_id = %s", (community_id,))
            for i, cv in enumerate(values):
                cur.execute(
                    "INSERT INTO chip_values (id, community_id, image, value, sort_order) VALUES (%s,%s,%s,%s,%s)",
                    (cv["id"], community_id, cv.get("image"), cv.get("value"), i),
                )
        conn.commit()
    return jsonify({"ok": True, "updatedAt": row[0].isoformat()})


@app.route("/api/v2/communities/<community_id>/paybox-links", methods=["POST"])
def v2_add_paybox_link(community_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    link_id, name, link = body.get("id"), body.get("name"), body.get("link")
    if not link_id or not link:
        return jsonify({"error": "id and link required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO paybox_links (id, community_id, name, link) VALUES (%s,%s,%s,%s) "
                "ON CONFLICT (id) DO NOTHING",
                (link_id, community_id, name, link),
            )
            # First link added becomes the active one automatically, same as the client.
            cur.execute(
                "UPDATE communities SET active_paybox_link_id = %s "
                "WHERE id = %s AND active_paybox_link_id IS NULL",
                (link_id, community_id),
            )
        conn.commit()
    return jsonify({"id": link_id}), 201


@app.route("/api/v2/communities/<community_id>/paybox-links", methods=["PUT"])
def v2_edit_paybox_links(community_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    # Bulk in-place edit of name/link on existing entries - matches data-save-paybox-entries.
    body = request.get_json(silent=True) or {}
    links = body.get("links")
    if links is None:
        return jsonify({"error": "links required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            for pl in links:
                cur.execute(
                    "UPDATE paybox_links SET name = %s, link = %s WHERE id = %s AND community_id = %s",
                    (pl.get("name"), pl.get("link"), pl["id"], community_id),
                )
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/communities/<community_id>/paybox-links/<link_id>", methods=["DELETE"])
def v2_delete_paybox_link(community_id, link_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM paybox_links WHERE id = %s AND community_id = %s", (link_id, community_id))
            deleted = cur.rowcount
            cur.execute("SELECT active_paybox_link_id FROM communities WHERE id = %s", (community_id,))
            row = cur.fetchone()
            if row and row[0] == link_id:
                cur.execute("SELECT id FROM paybox_links WHERE community_id = %s LIMIT 1", (community_id,))
                fallback = cur.fetchone()
                cur.execute(
                    "UPDATE communities SET active_paybox_link_id = %s WHERE id = %s",
                    (fallback[0] if fallback else None, community_id),
                )
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


# Group Bit links - same shape and endpoints as paybox-links above, added later so a
# community can offer either (or both) as its shared group-payment option.
@app.route("/api/v2/communities/<community_id>/bit-links", methods=["POST"])
def v2_add_bit_link(community_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    link_id, name, link = body.get("id"), body.get("name"), body.get("link")
    if not link_id or not link:
        return jsonify({"error": "id and link required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO bit_links (id, community_id, name, link) VALUES (%s,%s,%s,%s) "
                "ON CONFLICT (id) DO NOTHING",
                (link_id, community_id, name, link),
            )
            # First link added becomes the active one automatically, same as the client.
            cur.execute(
                "UPDATE communities SET active_bit_link_id = %s "
                "WHERE id = %s AND active_bit_link_id IS NULL",
                (link_id, community_id),
            )
        conn.commit()
    return jsonify({"id": link_id}), 201


@app.route("/api/v2/communities/<community_id>/bit-links", methods=["PUT"])
def v2_edit_bit_links(community_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    # Bulk in-place edit of name/link on existing entries - matches data-save-bit-entries.
    body = request.get_json(silent=True) or {}
    links = body.get("links")
    if links is None:
        return jsonify({"error": "links required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            for bl in links:
                cur.execute(
                    "UPDATE bit_links SET name = %s, link = %s WHERE id = %s AND community_id = %s",
                    (bl.get("name"), bl.get("link"), bl["id"], community_id),
                )
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/communities/<community_id>/bit-links/<link_id>", methods=["DELETE"])
def v2_delete_bit_link(community_id, link_id):
    denied = _guard(community_id=community_id, need="community_admin")
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM bit_links WHERE id = %s AND community_id = %s", (link_id, community_id))
            deleted = cur.rowcount
            cur.execute("SELECT active_bit_link_id FROM communities WHERE id = %s", (community_id,))
            row = cur.fetchone()
            if row and row[0] == link_id:
                cur.execute("SELECT id FROM bit_links WHERE community_id = %s LIMIT 1", (community_id,))
                fallback = cur.fetchone()
                cur.execute(
                    "UPDATE communities SET active_bit_link_id = %s WHERE id = %s",
                    (fallback[0] if fallback else None, community_id),
                )
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


# ---------- Phase 4: write endpoints for the seating/buy-in feature area ----------
# Buy-ins/cashouts/game_players are separate rows, so structural writes (add, delete-by-id)
# need no conflict token, same reasoning as Phase 3's roster endpoints.
#
# Seats are different: `games.seats` is one JSONB array column, and two players seating
# themselves in the SAME game at the SAME time is exactly the scenario that caused the
# real invite-join lost-update race fixed earlier this app's life (one save's seats array
# silently overwriting the other's). Rather than a read-modify-write + updated_at token
# (which would just rebuild that same race at smaller scope), every seat mutation below is
# a single atomic UPDATE using jsonb_set against the CURRENT row under Postgres's own row
# lock - "claim this seat only if it's still empty" is one statement with a WHERE guard, so
# two concurrent claims of the same seat resolve to exactly one winner with no app-level
# retry loop at all.


# The night's treasurer's name, for the games list (summaries carry no players).
_TREASURER_NAME_SQL = (
    "(SELECT gp.name FROM game_players gp WHERE gp.game_id = games.id AND gp.player_id = games.treasurer_id)"
)
# A tournament night's registration counts, for its card (pending, approved).
_REG_COUNTS_SQL = (
    ", (SELECT count(*) FROM tournament_registrations r WHERE r.game_id = games.id AND r.status = 'pending')"
    ", (SELECT count(*) FROM tournament_registrations r WHERE r.game_id = games.id AND r.status = 'approved')"
    ", tournament_state"
    # the result without its full places list - the card only shows the winner and the count
    ", tournament_results - 'places'"
    ", unlocked"
)


def _row_to_game_summary(row):
    return {
        "treasurerName": row[9] if len(row) > 9 else None,
        "id": row[0], "communityId": row[1], "name": row[2],
        "date": row[3].isoformat() if row[3] else None,
        "createdByName": row[4], "closed": row[5],
        "updatedAt": row[6].isoformat() if row[6] else None,
        "createdBy": _pub(row[7]) if len(row) > 7 else None,
        "createdAt": row[8].isoformat() if len(row) > 8 and row[8] else None,
        "gameType": row[10] if len(row) > 10 else "cash",
        "tournamentSettings": row[11] if len(row) > 11 else None,
        "regPending": row[12] if len(row) > 12 else 0,
        "regApproved": row[13] if len(row) > 13 else 0,
        "tournamentState": row[14] if len(row) > 14 else None,
        "tournamentResults": row[15] if len(row) > 15 else None,
        "unlocked": bool(row[16]) if len(row) > 16 else False,
    }


@app.route("/api/v2/games", methods=["POST"])
def v2_create_game():
    body = request.get_json(silent=True) or {}
    gid, community_id = body.get("id"), body.get("communityId")
    if not gid or not community_id:
        return jsonify({"error": "id and communityId required"}), 400
    name, date, created_by_name = body.get("name"), body.get("date"), body.get("createdByName")
    creator_player_id, creator_player_name = body.get("creatorPlayerId"), body.get("creatorPlayerName")
    denied = _guard(community_id=community_id)
    if denied:
        return denied
    # A tournament night: a club admin's to open, with its own copy of the settings.
    game_type = body.get("gameType") or "cash"
    tour_settings = body.get("tournamentSettings")
    if game_type not in ("cash", "tournament", "stats"):
        return jsonify({"error": "invalid gameType"}), 400
    # A statistics-only night is the super admin's to open.
    if game_type == "stats" and not _caller()["is_super"]:
        return _forbidden()
    if game_type == "tournament":
        denied = _guard(community_id=community_id, need="community_admin")
        if denied:
            return denied
        if not isinstance(tour_settings, dict) or len(json.dumps(tour_settings)) > 20000:
            return jsonify({"error": "tournamentSettings must be an object (up to 20KB)"}), 400
    else:
        tour_settings = None
    # Only an id this caller actually is (see _caller) - else this device's own id.
    caller = _caller()
    created_by = _own_id(caller, body.get("createdBy")) or caller["client_id"] or None
    with get_db() as conn:
        with conn.cursor() as cur:
            seats = [None] * 9
            if creator_player_id:
                seats[0] = creator_player_id
            cur.execute(
                "INSERT INTO games (id, community_id, name, date, created_by_name, created_by, seats, live_chips, "
                "game_type, tournament_settings) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (id) DO NOTHING",
                (gid, community_id, name, date, created_by_name, created_by, Json(seats),
                 Json({creator_player_id: 0} if creator_player_id else {}),
                 game_type, Json(tour_settings) if tour_settings is not None else None),
            )
            if creator_player_id:
                cur.execute(
                    "INSERT INTO game_players (game_id, player_id, name) VALUES (%s,%s,%s) "
                    "ON CONFLICT (game_id, player_id) DO NOTHING",
                    (gid, creator_player_id, creator_player_name),
                )
        conn.commit()
        # the new night in full, in this same answer - the app used to ask for it right after
        # (one more trip from the phone before the table could open)
        try:
            with conn.cursor() as cur:
                cur.execute(_GAME_BASE_COLUMNS + " WHERE id = %s", (gid,))
                row = cur.fetchone()
                game = _games_full(cur, [row])[0] if row else None
        except Exception:
            game = None
    return jsonify({"id": gid, **({"game": game} if game else {})}), 201


@app.route("/api/v2/games/<game_id>", methods=["PATCH"])
def v2_update_game(game_id):
    body = request.get_json(silent=True) or {}
    updated_at = body.get("updatedAt")
    if not updated_at:
        return jsonify({"error": "updatedAt required"}), 400
    # Closing / reopening the night happens automatically from any member's app (everyone
    # cashed out, or a lone player's closed table reopened), so that's for any member;
    # renaming the table is the table admin's.
    denied = _guard(game_id=game_id, need="table_admin" if ("name" in body or "tournamentSettings" in body) else "member")
    if denied:
        return denied
    if "tournamentSettings" in body:
        ts = body["tournamentSettings"]
        if not isinstance(ts, dict) or len(json.dumps(ts)) > 20000:
            return jsonify({"error": "tournamentSettings must be an object (up to 20KB)"}), 400
    fields, params = [], []
    if "name" in body:
        fields.append("name = %s"); params.append(body["name"])
    if "tournamentSettings" in body:
        # this night's own copy - only on a tournament night that's still open
        fields.append("tournament_settings = %s"); params.append(Json(body["tournamentSettings"]))
    if "closed" in body:
        fields.append("closed = %s"); params.append(bool(body["closed"]))
        if body["closed"]:
            fields.append("unlocked = FALSE")   # a night closed again is locked again
    if not fields:
        return jsonify({"error": "no fields to update"}), 400
    fields.append("updated_at = now()")
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE games SET {', '.join(fields)} "
                "WHERE id = %s AND updated_at = %s::timestamptz"
                + (" AND game_type = 'tournament' AND NOT closed" if "tournamentSettings" in body else "")
                + " RETURNING updated_at",
                (*params, game_id, updated_at),
            )
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"conflict": True}), 409
        conn.commit()
    return jsonify({"ok": True, "updatedAt": row[0].isoformat()})


@app.route("/api/v2/games/<game_id>/lock", methods=["POST"])
def v2_lock_game(game_id):
    """{locked: false} unlocks a finished night for edits, {locked: true} locks it back -
    club admins (and the super admin) only."""
    body = request.get_json(silent=True) or {}
    denied = _guard(game_id=game_id, need="community_admin")
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            locked = bool(body.get("locked", True))
            # a statistics night has no other "end": locking closes it, unlocking opens it
            cur.execute("UPDATE games SET unlocked = %s, closed = CASE WHEN game_type = 'stats' THEN %s ELSE closed END, "
                        "updated_at = now() WHERE id = %s RETURNING updated_at", (not locked, locked, game_id))
            row = cur.fetchone()
        conn.commit()
    if not row:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True, "updatedAt": row[0].isoformat()})


@app.route("/api/v2/games/<game_id>", methods=["DELETE"])
def v2_delete_game(game_id):
    denied = _guard(game_id=game_id, need="table_admin")
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM games WHERE id = %s", (game_id,))
            deleted = cur.rowcount
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/players", methods=["POST"])
def v2_add_game_player(game_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    # The "everyone who's ever sat here" list - upsert, never removed just because a seat
    # gets cleared (only the full remove-from-game purge below drops someone from it).
    body = request.get_json(silent=True) or {}
    player_id, name = body.get("id"), body.get("name")
    if not player_id:
        return jsonify({"error": "id required"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO game_players (game_id, player_id, name) VALUES (%s,%s,%s) "
                "ON CONFLICT (game_id, player_id) DO NOTHING",
                (game_id, player_id, name),
            )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True}), 201


@app.route("/api/v2/games/<game_id>/seats/<int:seat_index>", methods=["POST"])
def v2_claim_seat(game_id, seat_index):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    # Atomic "sit here only if it's still empty" - see the section comment above. Also
    # upserts game_players and initializes live_chips for this player, in the same
    # transaction, matching seatPlayerIfRoom's bundled side effects client-side.
    body = request.get_json(silent=True) or {}
    player_id, name = body.get("playerId"), body.get("name")
    gender = body.get("gender") if body.get("gender") in ("male", "female") else None
    if not _valid_id(player_id):
        return jsonify({"error": "playerId required"}), 400
    if not 0 <= seat_index < _MAX_SEATS:
        return jsonify({"error": "seat index out of range"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            # `seats -> i` returns SQL NULL (not JSON null) for an out-of-range index, so
            # the "slot is empty" check alone rejects the append case (growing 9->10
            # seats) - the array_length branch below covers exactly that: the slot is the
            # very next position past the current end. Anything further out of range
            # falls through to the conflict branch rather than risking jsonb_set silently
            # appending at the wrong position.
            cur.execute(
                "UPDATE games SET seats = jsonb_set(seats, %s, %s::jsonb, true), updated_at = now() "
                "WHERE id = %s AND ("
                "  jsonb_array_length(seats) = %s "
                "  OR (jsonb_array_length(seats) > %s AND seats -> %s = 'null'::jsonb)"
                # Never the same player in two seats (a second device of the same person,
                # or a stale screen) - that's a conflict like a taken seat.
                ") AND NOT (seats @> %s::jsonb) RETURNING seats, updated_at",
                ([str(seat_index)], json.dumps(player_id), game_id, seat_index, seat_index, seat_index, json.dumps([player_id])),
            )
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"conflict": True}), 409
            cur.execute(
                "INSERT INTO game_players (game_id, player_id, name, gender) VALUES (%s,%s,%s,%s) "
                "ON CONFLICT (game_id, player_id) DO NOTHING",
                (game_id, player_id, name, gender),
            )
            cur.execute(
                "UPDATE games SET live_chips = live_chips || %s::jsonb "
                "WHERE id = %s AND NOT (live_chips ? %s)",
                (json.dumps({player_id: 0}), game_id, player_id),
            )
        conn.commit()
    return jsonify({"ok": True, "seats": row[0], "updatedAt": row[1].isoformat()})


@app.route("/api/v2/games/<game_id>/seats/batch", methods=["POST"])
def v2_claim_seats_batch(game_id):
    """Seat several players at once (the seat picker's multi-pick), each with the same entry
    buy-in - one request, one transaction. Seats are filled from `start` going around the 9
    table seats, then the 10th. Body: {start, players: [{playerId, name, gender?}],
    entry: {amount, actorName, ids: {playerId: buyinId}}?}. Answers the new seats and who
    got which seat; players already seated, or past the free seats, are left out."""
    denied = _guard(game_id=game_id, need="table_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    players = body.get("players")
    start = body.get("start")
    entry = body.get("entry") or None
    if not isinstance(players, list) or not players or len(players) > _MAX_SEATS or not isinstance(start, int) or not 0 <= start < _MAX_SEATS:
        return jsonify({"error": "start and players required"}), 400
    for pl in players:
        if not isinstance(pl, dict) or not _valid_id(pl.get("playerId")):
            return jsonify({"error": "each player needs a playerId"}), 400
    if entry is not None:
        ids = entry.get("ids") if isinstance(entry, dict) else None
        if not _valid_amount(entry.get("amount")) or not isinstance(ids, dict) or not all(_valid_id(ids.get(pl["playerId"])) for pl in players):
            return jsonify({"error": "entry needs a positive amount and a buy-in id per player"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT seats, treasurer_id, community_id FROM games WHERE id = %s FOR UPDATE", (game_id,))
            row = cur.fetchone()
            if not row:
                conn.rollback()
                return jsonify({"error": "not found"}), 404
            seats = list(row[0] or [])
            seats += [None] * (_MAX_SEATS - len(seats))
            table = _MAX_SEATS - 1
            if start == table:
                order = [table] if all(seats[:table]) and not seats[table] else []
            else:
                order = [(start + k) % table for k in range(table) if not seats[(start + k) % table]]
                if not seats[table]:
                    order.append(table)
            seated = []
            for pl in players:
                pid = pl["playerId"]
                if pid in seats or not order:
                    continue
                idx = order.pop(0)
                seats[idx] = pid
                seated.append({"playerId": pid, "seatIndex": idx})
                gender = pl.get("gender") if pl.get("gender") in ("male", "female") else None
                cur.execute(
                    "INSERT INTO game_players (game_id, player_id, name, gender) VALUES (%s,%s,%s,%s) "
                    "ON CONFLICT (game_id, player_id) DO NOTHING",
                    (game_id, pid, pl.get("name"), gender),
                )
            # The stored array keeps its length unless the 10th seat is now taken.
            while len(seats) > len(row[0] or []) and seats[-1] is None:
                seats.pop()
            entered = []
            if seated:
                cur.execute(
                    "UPDATE games SET seats = %s::jsonb, live_chips = %s::jsonb || live_chips, updated_at = now() WHERE id = %s RETURNING updated_at",
                    (json.dumps(seats), json.dumps({s["playerId"]: 0 for s in seated}), game_id),
                )
                updated_at = cur.fetchone()[0]
                if entry is not None:
                    # An entry is only a first buy-in - a player who already bought in tonight
                    # (seated again after leaving) gets no second one. With a treasurer, a table
                    # admin may still record entries (see _money_denied).
                    for s in seated:
                        cur.execute("SELECT 1 FROM buyins WHERE game_id = %s AND player_id = %s LIMIT 1", (game_id, s["playerId"]))
                        if cur.fetchone():
                            continue
                        bid = entry["ids"][s["playerId"]]
                        cur.execute(
                            "INSERT INTO buyins (id, game_id, player_id, amount, ts, actor_name) VALUES (%s,%s,%s,%s,now(),%s) "
                            "ON CONFLICT (id) DO NOTHING",
                            (bid, game_id, s["playerId"], entry["amount"], entry.get("actorName")),
                        )
                        entered.append({"playerId": s["playerId"], "id": bid})
            else:
                cur.execute("SELECT updated_at FROM games WHERE id = %s", (game_id,))
                updated_at = cur.fetchone()[0]
        conn.commit()
    return jsonify({"ok": True, "seats": seats, "seated": seated, "entered": entered, "updatedAt": updated_at.isoformat()})


@app.route("/api/v2/games/<game_id>/seats/<int:seat_index>", methods=["DELETE"])
def v2_clear_seat(game_id, seat_index):
    # Clearing a seat: a table admin, or the player in it (cancelling a mistaken join).
    occupant = _seat_occupant(game_id, seat_index)
    denied = _guard(game_id=game_id, need="table_admin", players=[occupant] if occupant else None)
    if denied:
        return denied
    # Clearing a seat also drops that player's buy-ins in THIS game and their live_chips
    # entry and now their game_players row too (a removed player is as if never there).
    with get_db() as conn:
        with conn.cursor() as cur:
            # Read the OLD occupant before clearing - RETURNING on the same UPDATE would
            # read the value after it's already been set to null (confirmed by testing:
            # the cleared player's buy-ins and live_chips entry silently survived).
            # FOR UPDATE: lock the game row between reading the occupant and clearing the
            # seat - otherwise a concurrent seat swap could move a DIFFERENT player into
            # this seat in between, and we'd null them out of the table while deleting
            # the buy-ins of the player who had just moved away.
            cur.execute("SELECT seats -> %s FROM games WHERE id = %s FOR UPDATE", (seat_index, game_id))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "not found"}), 404
            player_id = row[0]  # psycopg2 decodes the jsonb scalar directly - str or None
            cur.execute(
                "UPDATE games SET seats = jsonb_set(seats, %s, 'null'::jsonb), updated_at = now() "
                "WHERE id = %s RETURNING updated_at",
                ([str(seat_index)], game_id),
            )
            updated_at = cur.fetchone()[0]
            if player_id:
                cur.execute("DELETE FROM buyins WHERE game_id = %s AND player_id = %s", (game_id, player_id))
                # Taken off the table = as if never in tonight's game: also gone from the
                # night's player list (so not a ₪0 row in the results or the stats).
                # Sitting down again re-adds them.
                cur.execute("DELETE FROM game_players WHERE game_id = %s AND player_id = %s", (game_id, player_id))
                cur.execute("DELETE FROM paybox_payments WHERE game_id = %s AND player_id = %s", (game_id, player_id))
                cur.execute(
                    "UPDATE games SET live_chips = live_chips - %s WHERE id = %s", (player_id, game_id)
                )
        conn.commit()
    return jsonify({"ok": True, "updatedAt": updated_at.isoformat()})


# ---------- Join requests: "I'm the club's existing <name>" from a new device ----------
# Entering the app takes only a name now. A name that matches a roster row already linked
# to another device asks to become that player; anyone seated (not cashed out) at an open
# table in the club, or a club admin, approves or rejects. Until then the requester waits.
_JOIN_REQUEST_TTL = "1 day"


def _can_decide_joins(cur, caller, community_id):
    # As a member of the club - its admins, or anyone sitting at one of its open tables. The
    # super admin's reach over every club doesn't count here, or they'd be asked about
    # every club's newcomers.
    r = _rights(cur, {**caller, "is_super": False}, community_id)
    if r["community_admin"]:
        return True
    if not r["my_players"]:
        return False
    cur.execute(
        "SELECT g.id, g.seats FROM games g WHERE g.community_id = %s AND NOT g.closed", (community_id,)
    )
    for gid, seats in cur.fetchall():
        sitting = [pid for pid in (seats or []) if pid in r["my_players"]]
        if not sitting:
            continue
        cur.execute("SELECT player_id FROM cashouts WHERE game_id = %s AND player_id = ANY(%s)", (gid, sitting))
        if len(cur.fetchall()) < len(sitting):
            return True
    return False


def _join_request_json(row, requester_name=None):
    rid, community_id, game_id, player_id, name, status, decided_by_name = row
    return {"id": rid, "communityId": community_id, "gameId": game_id, "playerId": player_id,
            "name": name, "status": status, "decidedByName": decided_by_name,
            "requesterName": requester_name}


@app.route("/api/v2/communities/<community_id>/join-requests", methods=["POST"])
def v2_create_join_request(community_id):
    denied = _guard(community_id=community_id)
    if denied:
        return denied
    caller = _caller()
    if not caller["client_id"]:
        return jsonify({"error": "client id required"}), 400
    body = request.get_json(silent=True) or {}
    player_id, game_id = body.get("playerId"), body.get("gameId")
    if not _valid_id(player_id) or (game_id is not None and not _valid_id(game_id)):
        return jsonify({"error": "playerId required"}), 400
    requester_name = (str(body.get("requesterName") or caller.get("name") or "").strip()[:80]) or None
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT name FROM roster_players WHERE id = %s AND community_id = %s", (player_id, community_id)
            )
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"error": "not found"}), 404
            # One open request per device per club - asking again replaces the last one.
            cur.execute(
                "DELETE FROM join_requests WHERE community_id = %s AND client_id = %s AND status <> 'approved'",
                (community_id, caller["client_id"]),
            )
            rid = secrets.token_hex(8)
            cur.execute(
                "INSERT INTO join_requests (id, community_id, game_id, player_id, client_id, name, requester_name) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (rid, community_id, game_id, player_id, caller["client_id"], row[0], requester_name),
            )
        conn.commit()
    return jsonify({"id": rid, "status": "pending"})


@app.route("/api/v2/join-requests/<request_id>", methods=["GET"])
def v2_get_join_request(request_id):
    # Only the device that asked can follow its own request. Once approved, it also gets
    # the same person's players in their other clubs (rows linked to the same device or
    # account as the approved one) - one approval brings all of them back.
    caller = _caller()
    others = []
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, community_id, game_id, player_id, name, status, decided_by_name FROM join_requests "
                "WHERE id = %s AND client_id = %s",
                (request_id, caller["client_id"]),
            )
            row = cur.fetchone()
            if row and row[5] == "approved":
                cur.execute(
                    "SELECT o.community_id, o.id FROM roster_players r "
                    "JOIN roster_players o ON o.client_id = r.client_id AND o.community_id <> r.community_id "
                    "WHERE r.id = %s AND r.community_id = %s AND r.client_id IS NOT NULL AND r.client_id <> r.id",
                    (row[3], row[1]),
                )
                others = [{"communityId": c, "playerId": pid} for c, pid in cur.fetchall()]
        conn.commit()
    if not row:
        return jsonify({"error": "not found"}), 404
    return jsonify({**_join_request_json(row), "otherPlayers": others})


@app.route("/api/v2/join-requests/pending", methods=["GET"])
def v2_pending_join_requests():
    # The requests this caller may decide on - for the approve/reject window.
    caller = _caller()
    out = []
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, community_id, game_id, player_id, name, status, decided_by_name, client_id, requester_name "
                f"FROM join_requests WHERE status = 'pending' AND created_at > now() - interval '{_JOIN_REQUEST_TTL}' ORDER BY created_at"
            )
            rows = cur.fetchall()
            allowed = {}
            for row in rows:
                if row[7] == caller["client_id"]:
                    continue
                cid = row[1]
                if cid not in allowed:
                    allowed[cid] = _can_decide_joins(cur, caller, cid)
                if allowed[cid]:
                    out.append(_join_request_json(row[:7], row[8]))
        conn.commit()
    return jsonify(out)


@app.route("/api/v2/join-requests/<request_id>/decide", methods=["POST"])
def v2_decide_join_request(request_id):
    caller = _caller()
    approve = bool((request.get_json(silent=True) or {}).get("approve"))
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT community_id, client_id FROM join_requests WHERE id = %s AND status = 'pending'", (request_id,))
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"error": "not found"}), 404
            if row[1] == caller["client_id"] or not _can_decide_joins(cur, caller, row[0]):
                conn.commit()
                return _forbidden()
            cur.execute(
                "UPDATE join_requests SET status = %s, decided_by_name = %s, decided_at = now() WHERE id = %s",
                ("approved" if approve else "rejected", caller.get("name"), request_id),
            )
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/treasurer", methods=["PUT"])
def v2_set_treasurer(game_id):
    """Tonight's treasurer. {"playerId": id} - a seated player takes it for themself, while
    there's none; {"playerId": null} - back to no treasurer, by the treasurer or a table
    admin."""
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    player_id = body.get("playerId")
    if player_id is not None and not _valid_id(player_id):
        return jsonify({"error": "playerId must be an id or null"}), 400
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT community_id, treasurer_id, seats FROM games WHERE id = %s", (game_id,))
            row = cur.fetchone()
            if not row:
                conn.commit()
                return jsonify({"error": "game not found"}), 404
            community_id, current, seats = row
            r = _rights(cur, caller, community_id, game_id)
            if player_id is None:
                if current and not (current in r["my_players"] or r["table_admin"] or caller["is_super"]):
                    conn.commit()
                    return _forbidden()
                cur.execute("UPDATE games SET treasurer_id = NULL, updated_at = now() WHERE id = %s", (game_id,))
            else:
                if player_id not in r["my_players"] or player_id not in (seats or []):
                    conn.commit()
                    return _forbidden()
                # Only while nobody has it - two players tapping at once: the first wins.
                cur.execute(
                    "UPDATE games SET treasurer_id = %s, updated_at = now() WHERE id = %s "
                    "AND (treasurer_id IS NULL OR treasurer_id = %s)",
                    (player_id, game_id, player_id),
                )
                if cur.rowcount == 0:
                    conn.commit()
                    return jsonify({"error": "there is already a treasurer"}), 409
        conn.commit()
    return jsonify({"ok": True, "treasurerId": player_id})


@app.route("/api/v2/games/<game_id>/seats/swap", methods=["PUT"])
def v2_swap_seats(game_id):
    # Moving players around the table is the table admin's (its creator, or a club admin) -
    # a player touching the table can't shuffle the others by accident.
    denied = _guard(game_id=game_id, need="table_admin")
    if denied:
        return denied
    # Single atomic UPDATE reading both old values off the same row image under the row
    # lock - no read-then-write round trip, so nothing to race against.
    body = request.get_json(silent=True) or {}
    from_index, to_index = body.get("fromIndex"), body.get("toIndex")
    if from_index is None or to_index is None:
        return jsonify({"error": "fromIndex and toIndex required"}), 400
    if not all(isinstance(i, int) and not isinstance(i, bool) and 0 <= i < _LEGACY_MAX_SEATS for i in (from_index, to_index)):
        return jsonify({"error": "seat index out of range"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE games SET seats = jsonb_set(jsonb_set(seats, %s, seats -> %s), %s, seats -> %s), "
                "updated_at = now() WHERE id = %s RETURNING seats, updated_at",
                ([str(to_index)], from_index, [str(from_index)], to_index, game_id),
            )
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "not found"}), 404
        conn.commit()
    return jsonify({"ok": True, "seats": row[0], "updatedAt": row[1].isoformat()})


@app.route("/api/v2/games/<game_id>/players/<player_id>", methods=["DELETE"])
def v2_remove_game_player(game_id, player_id):
    # A table admin, the player themself - or tonight's treasurer ("נכנס בטעות? הסר מהשולחן").
    denied = _guard(game_id=game_id, need="table_admin", players=[player_id])
    if denied and _game_treasurer(game_id) and _money_denied(game_id) is None:
        denied = None
    if denied:
        return denied
    # Full purge - the removeFromGame flow: drops game_players, buy-ins, paybox payments,
    # the cashout, live_chips, and clears their seat, all in one transaction. Reopens a
    # closed game if it was closed only because everyone (including this player) had
    # cashed out - matches maybeAutoCloseNight's inverse.
    with get_db() as conn:
        with conn.cursor() as cur:
            # FOR UPDATE: this rewrites the whole seats array from the value read here, so
            # a seat claimed by someone else in between would otherwise be silently lost.
            cur.execute("SELECT seats, closed FROM games WHERE id = %s FOR UPDATE", (game_id,))
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "not found"}), 404
            seats, closed = row

            cur.execute("DELETE FROM game_players WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            cur.execute("DELETE FROM buyins WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            cur.execute("DELETE FROM paybox_payments WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            cur.execute("DELETE FROM cashouts WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            cur.execute(
                "UPDATE games SET live_chips = live_chips - %s WHERE id = %s", (player_id, game_id)
            )
            if player_id in (seats or []):
                # Clear every matching seat, not just the first - defensive against a
                # player somehow ending up in more than one seat rather than leaving a
                # stray duplicate behind.
                new_seats = [None if s == player_id else s for s in seats]
                cur.execute("UPDATE games SET seats = %s WHERE id = %s", (Json(new_seats), game_id))
            cur.execute(
                "UPDATE games SET closed = %s, updated_at = now() WHERE id = %s",
                (False if closed else closed, game_id),
            )
        conn.commit()
    return jsonify({"ok": True})


# ---------- tournament registration ----------
def _tour_game(cur, game_id):
    """(entry total, error response) for an open tournament night."""
    cur.execute("SELECT game_type, closed, tournament_settings FROM games WHERE id = %s", (game_id,))
    row = cur.fetchone()
    if not row:
        return None, (jsonify({"error": "game not found"}), 404)
    game_type, closed, ts = row
    if game_type != "tournament" or closed:
        return None, (jsonify({"error": "not an open tournament"}), 400)
    ts = ts or {}
    try:
        total = float(ts.get("fee") or 0) + float(ts.get("prize") or 0)
    except (TypeError, ValueError):
        total = 0
    return total, None


def _approve_registration(cur, game_id, player_id, name, total):
    """Registered and paid: the registration row, the night's player row and the entry buy-in."""
    cur.execute(
        "INSERT INTO tournament_registrations (game_id, player_id, name, status, approved_at) "
        "VALUES (%s,%s,%s,'approved',now()) ON CONFLICT (game_id, player_id) "
        "DO UPDATE SET status = 'approved', approved_at = now(), name = COALESCE(EXCLUDED.name, tournament_registrations.name)",
        (game_id, player_id, name),
    )
    cur.execute(
        "INSERT INTO game_players (game_id, player_id, name) VALUES (%s,%s,%s) ON CONFLICT (game_id, player_id) DO NOTHING",
        (game_id, player_id, name),
    )
    if total > 0:
        cur.execute(
            "INSERT INTO buyins (id, game_id, player_id, amount, ts) VALUES (%s,%s,%s,%s,now()) ON CONFLICT (id) DO NOTHING",
            (f"reg:{game_id}:{player_id}", game_id, player_id, total),
        )


@app.route("/api/v2/games/<game_id>/registrations", methods=["POST"])
def v2_register_tournament(game_id):
    # A player asks to play (pending) - for their own player only; the table's admin may
    # register anyone straight away (approve: true), which also records the paid entry.
    body = request.get_json(silent=True) or {}
    player_id, name, approve = body.get("playerId"), (str(body.get("name") or "")[:80] or None), bool(body.get("approve"))
    if not _valid_id(player_id):
        return jsonify({"error": "playerId required"}), 400
    denied = _guard(game_id=game_id, need="table_admin", players=None if approve else [player_id])
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            total, err = _tour_game(cur, game_id)
            if err:
                conn.rollback()
                return err
            if approve:
                _approve_registration(cur, game_id, player_id, name, total)
            else:
                cur.execute(
                    "INSERT INTO tournament_registrations (game_id, player_id, name) VALUES (%s,%s,%s) "
                    "ON CONFLICT (game_id, player_id) DO NOTHING",
                    (game_id, player_id, name),
                )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True}), 201


@app.route("/api/v2/games/<game_id>/tournament/clock", methods=["POST"])
def v2_tournament_clock(game_id):
    # The table's admins run the clock: start, pause (or a break now), resume, and move it
    # by deltaMs (±1 minute, next / previous level). Times are the server's own.
    denied = _guard(game_id=game_id, need="table_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    action = body.get("action")
    now = int(time.time() * 1000)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT game_type, closed, tournament_state FROM games WHERE id = %s FOR UPDATE", (game_id,))
            row = cur.fetchone()
            if not row:
                conn.rollback()
                return jsonify({"error": "game not found"}), 404
            game_type, closed, st = row
            if game_type != "tournament" or closed:
                conn.rollback()
                return jsonify({"error": "not an open tournament"}), 400
            st = dict(st or {})
            if action == "start":
                if st.get("startedAt"):
                    conn.rollback()
                    return jsonify({"error": "already started"}), 409
                st = {"startedAt": now, "pausedAt": None, "pausedTotal": 0, "offset": 0, "pauseReason": None}
            elif not st.get("startedAt"):
                conn.rollback()
                return jsonify({"error": "not started"}), 400
            elif action == "pause":
                if not st.get("pausedAt"):
                    st["pausedAt"] = now
                st["pauseReason"] = "break" if body.get("reason") == "break" else None
            elif action == "resume":
                if st.get("pausedAt"):
                    st["pausedTotal"] = int(st.get("pausedTotal") or 0) + now - int(st["pausedAt"])
                st["pausedAt"], st["pauseReason"] = None, None
            elif action == "deal":
                # A deal is offered: the clock stops while the players left enter their chips
                # (the "chips" action with key "d<at>"), and the proposal is on screen.
                if not st.get("deal"):
                    st["deal"] = {"at": now, "wasPaused": bool(st.get("pausedAt"))}
                    if not st.get("pausedAt"):
                        st["pausedAt"], st["pauseReason"] = now, "deal"
            elif action == "deal_cancel":
                # No agreement: back to playing - the clock runs again if the deal stopped it.
                deal = st.pop("deal", None) or {}
                if not deal.get("wasPaused") and st.get("pausedAt") and st.get("pauseReason") == "deal":
                    st["pausedTotal"] = int(st.get("pausedTotal") or 0) + now - int(st["pausedAt"])
                    st["pausedAt"], st["pauseReason"] = None, None
            elif action == "adjust":
                try:
                    delta = int(body.get("deltaMs"))
                except (TypeError, ValueError):
                    conn.rollback()
                    return jsonify({"error": "deltaMs required"}), 400
                end = int(st["pausedAt"]) if st.get("pausedAt") else now
                elapsed = end - int(st["startedAt"]) - int(st.get("pausedTotal") or 0) + int(st.get("offset") or 0)
                st["offset"] = int(st.get("offset") or 0) + max(delta, -elapsed)   # never before the start
            else:
                conn.rollback()
                return jsonify({"error": "invalid action"}), 400
            cur.execute("UPDATE games SET tournament_state = %s, updated_at = now() WHERE id = %s", (Json(st), game_id))
        conn.commit()
    return jsonify({"ok": True, "state": st, "serverNow": now})


@app.route("/api/v2/games/<game_id>/tournament/finish", methods=["POST"])
def v2_tournament_finish(game_id):
    # The table's admin ends the tournament: every registered player's place and prize (the
    # client works them out - the regular payout or an agreed deal, rounded to ₪5). Each
    # player gets a cashout of their prize (0 for the rest), so the night's profit/loss per
    # player comes out right everywhere, and the night is closed.
    denied = _guard(game_id=game_id, need="table_admin")
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    places, deal = body.get("places"), body.get("deal")
    if not isinstance(places, list) or not places:
        return jsonify({"error": "places required"}), 400
    if deal not in (None, "guarantee", "icm", "manual"):
        return jsonify({"error": "invalid deal"}), 400
    now = int(time.time() * 1000)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT game_type, closed, tournament_state FROM games WHERE id = %s FOR UPDATE", (game_id,))
            row = cur.fetchone()
            if not row:
                conn.rollback()
                return jsonify({"error": "game not found"}), 404
            game_type, closed, st = row
            if game_type != "tournament" or closed:
                conn.rollback()
                return jsonify({"error": "not an open tournament"}), 400
            cur.execute("SELECT player_id, name FROM tournament_registrations WHERE game_id = %s AND status = 'approved'", (game_id,))
            regs = dict(cur.fetchall())
            seen, out = set(), []
            for i, pl in enumerate(places):
                pid = (pl or {}).get("playerId")
                prize = (pl or {}).get("prize", 0)
                if pid not in regs or pid in seen or not _valid_amount(prize, allow_zero=True):
                    conn.rollback()
                    return jsonify({"error": "invalid places"}), 400
                seen.add(pid)
                out.append({"playerId": pid, "name": regs[pid], "place": i + 1, "prize": float(prize)})
            if seen != set(regs):
                conn.rollback()
                return jsonify({"error": "every registered player needs a place"}), 400
            cur.execute("SELECT COALESCE(sum(amount), 0) FROM buyins WHERE game_id = %s", (game_id,))
            paid_in = float(cur.fetchone()[0] or 0)
            total = sum(o["prize"] for o in out)
            if total > paid_in + 0.5:
                conn.rollback()
                return jsonify({"error": "prizes exceed what was paid in"}), 400
            for o in out:
                cur.execute(
                    "INSERT INTO cashouts (game_id, player_id, amount, ts) VALUES (%s,%s,%s,now()) "
                    "ON CONFLICT (game_id, player_id) DO UPDATE SET amount = EXCLUDED.amount, ts = now()",
                    (game_id, o["playerId"], o["prize"]),
                )
            winner = out[0]
            results = {"finishedAt": now, "deal": deal, "pot": total, "paidIn": paid_in, "count": len(out),
                       "winner": {"playerId": winner["playerId"], "name": winner["name"], "prize": winner["prize"]},
                       "places": out}
            st = dict(st or {})
            st.pop("deal", None)
            if st.get("startedAt") and not st.get("pausedAt"):
                st["pausedAt"], st["pauseReason"] = now, "finished"
            cur.execute("UPDATE games SET tournament_results = %s, tournament_state = %s, closed = true, unlocked = false, updated_at = now() WHERE id = %s",
                        (Json(results), Json(st), game_id))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/registrations/<player_id>/action", methods=["POST"])
def v2_registration_action(game_id, player_id):
    # During the tournament. The player themself (or the table's admin): bust (went out),
    # chips (their count at a break), request_rebuy / request_addon, cancel_request.
    # The table's admin only: unbust, rebuy / addon (paid - recorded as a buy-in; a re-buy
    # also brings a busted player back), decline (a pending request).
    body = request.get_json(silent=True) or {}
    action = body.get("action")
    own_ok = action in ("bust", "chips", "request_rebuy", "request_addon", "cancel_request")
    denied = _guard(game_id=game_id, need="table_admin", players=[player_id] if own_ok else None)
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT game_type, closed, tournament_settings FROM games WHERE id = %s", (game_id,))
            g = cur.fetchone()
            if not g or g[0] != "tournament" or g[1]:
                conn.rollback()
                return jsonify({"error": "not an open tournament"}), 400
            ts = g[2] or {}
            cur.execute("SELECT status, busted_at FROM tournament_registrations WHERE game_id = %s AND player_id = %s FOR UPDATE",
                        (game_id, player_id))
            reg = cur.fetchone()
            if not reg or reg[0] != "approved":
                conn.rollback()
                return jsonify({"error": "not a registered player"}), 404
            entry = float(ts.get("fee") or 0) + float(ts.get("prize") or 0)
            level = body.get("level") if isinstance(body.get("level"), int) else None
            if action == "bust":
                cur.execute("UPDATE tournament_registrations SET busted_at = COALESCE(busted_at, now()), bust_level = %s, "
                            "pending_action = NULL WHERE game_id = %s AND player_id = %s", (level, game_id, player_id))
            elif action == "unbust":
                cur.execute("UPDATE tournament_registrations SET busted_at = NULL, bust_level = NULL "
                            "WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            elif action == "chips":
                chips, key = body.get("chips"), str(body.get("key") or "")[:40]
                if not _valid_amount(chips, allow_zero=True) or not key:
                    conn.rollback()
                    return jsonify({"error": "chips and key required"}), 400
                cur.execute("UPDATE tournament_registrations SET chips = %s, chips_key = %s, chips_level = %s "
                            "WHERE game_id = %s AND player_id = %s", (chips, key, level, game_id, player_id))
            elif action in ("request_rebuy", "request_addon"):
                cur.execute("UPDATE tournament_registrations SET pending_action = %s WHERE game_id = %s AND player_id = %s",
                            (action.split("_")[1], game_id, player_id))
            elif action in ("cancel_request", "decline"):
                cur.execute("UPDATE tournament_registrations SET pending_action = NULL WHERE game_id = %s AND player_id = %s",
                            (game_id, player_id))
            elif action == "rebuy":
                price = float(ts.get("rebuyPrice") if ts.get("rebuyPrice") is not None else entry)
                # the client's opId makes a retried request the same re-buy (no double charge)
                op = body.get("opId")
                suffix = op if _valid_id(op) else str(int(time.time() * 1000))
                cur.execute("INSERT INTO buyins (id, game_id, player_id, amount, ts) VALUES (%s,%s,%s,%s,now()) "
                            "ON CONFLICT (id) DO NOTHING",
                            (f"rb:{game_id}:{player_id}:{suffix}", game_id, player_id, price))
                # a re-buy adds its stack to the player's last count (they had 0 at a break, now
                # they have the re-buy chips) - a new re-buy row only, not a retried one
                stack = _num(ts.get("rebuyChips")) or _num(ts.get("chips")) or 0
                cur.execute("UPDATE tournament_registrations SET busted_at = NULL, bust_level = NULL, pending_action = NULL, "
                            "chips = CASE WHEN chips IS NULL THEN NULL ELSE chips + %s END "
                            "WHERE game_id = %s AND player_id = %s AND %s",
                            (stack, game_id, player_id, cur.rowcount > 0))
                cur.execute("UPDATE tournament_registrations SET busted_at = NULL, bust_level = NULL, pending_action = NULL "
                            "WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            elif action == "addon":
                price = float(ts.get("addOnPrice") if ts.get("addOnPrice") is not None else entry)
                cur.execute("INSERT INTO buyins (id, game_id, player_id, amount, ts) VALUES (%s,%s,%s,%s,now()) "
                            "ON CONFLICT (id) DO NOTHING", (f"ao:{game_id}:{player_id}", game_id, player_id, price))
                added = cur.rowcount > 0
                # the add-on's stack joins the player's last count too (once)
                stack = _num(ts.get("addOnChips")) or _num(ts.get("chips")) or 0
                cur.execute("UPDATE tournament_registrations SET pending_action = NULL, "
                            "chips = CASE WHEN chips IS NULL OR NOT %s THEN chips ELSE chips + %s END "
                            "WHERE game_id = %s AND player_id = %s",
                            (added, stack, game_id, player_id))
            else:
                conn.rollback()
                return jsonify({"error": "invalid action"}), 400
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/registrations/<player_id>/approve", methods=["POST"])
def v2_approve_registration(game_id, player_id):
    denied = _guard(game_id=game_id, need="table_admin")
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            total, err = _tour_game(cur, game_id)
            if err:
                conn.rollback()
                return err
            cur.execute("SELECT name FROM tournament_registrations WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            row = cur.fetchone()
            if not row:
                conn.rollback()
                return jsonify({"error": "no such registration"}), 404
            _approve_registration(cur, game_id, player_id, row[0], total)
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/registrations/<player_id>", methods=["DELETE"])
def v2_remove_registration(game_id, player_id):
    # A pending request: the player themself or the table's admin (decline). An approved
    # one: the table's admin only - and its entry buy-in goes with it.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM tournament_registrations WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            row = cur.fetchone()
        conn.commit()
    if not row:
        return jsonify({"error": "no such registration"}), 404
    denied = _guard(game_id=game_id, need="table_admin", players=[player_id] if row[0] == "pending" else None)
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM tournament_registrations WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            if row[0] == "approved":
                cur.execute("DELETE FROM buyins WHERE game_id = %s AND player_id = %s AND (id = %s OR id LIKE %s OR id = %s)",
                            (game_id, player_id, f"reg:{game_id}:{player_id}", f"rb:{game_id}:{player_id}:%", f"ao:{game_id}:{player_id}"))
                cur.execute(
                    "DELETE FROM game_players gp WHERE gp.game_id = %s AND gp.player_id = %s "
                    "AND NOT EXISTS (SELECT 1 FROM buyins b WHERE b.game_id = gp.game_id AND b.player_id = gp.player_id)",
                    (game_id, player_id),
                )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/buyins", methods=["POST"])
def v2_add_buyin(game_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    buyin_id, player_id, amount = body.get("id"), body.get("playerId"), body.get("amount")
    denied = _money_denied(game_id, entry_for=player_id if _valid_id(player_id) else None)
    if denied:
        return denied
    actor_name = body.get("actorName")
    if not _valid_id(buyin_id) or not _valid_id(player_id) or amount is None:
        return jsonify({"error": "id, playerId and amount required"}), 400
    if not _valid_amount(amount):
        return jsonify({"error": "amount must be a positive number"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            # A playerId that isn't actually seated in THIS game used to insert just fine
            # (no FK, nothing cross-checks it) - confirmed live as a ₪50 buy-in that landed
            # on a player_id ("pA") nobody at the table ever had, silently unbalancing the
            # night with no trace of how it got there. Reject it up front instead.
            cur.execute("SELECT 1 FROM game_players WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            if not cur.fetchone():
                conn.rollback()
                return jsonify({"error": "player not in this game"}), 400
            # ON CONFLICT DO NOTHING: the id is generated client-side, so a request retried
            # after a timeout (the first attempt actually landed) is a no-op instead of a
            # 500 - and the client never has to fall back to a second buy-in with a NEW id,
            # which is how a flaky connection used to double-charge a player.
            cur.execute(
                "INSERT INTO buyins (id, game_id, player_id, amount, ts, actor_name) VALUES (%s,%s,%s,%s,now(),%s) "
                "ON CONFLICT (id) DO NOTHING",
                (buyin_id, game_id, player_id, amount, actor_name),
            )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
            if cur.rowcount == 0:
                conn.rollback()
                return jsonify({"error": "game not found"}), 404
        conn.commit()
    return jsonify({"id": buyin_id}), 201


@app.route("/api/v2/games/<game_id>/buyins/bulk", methods=["POST"])
def v2_add_buyins_bulk(game_id):
    denied = _guard(game_id=game_id) or _money_denied(game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    buyins = body.get("buyins")
    if not buyins or not isinstance(buyins, list):
        return jsonify({"error": "buyins required"}), 400
    for b in buyins:
        if not isinstance(b, dict) or not _valid_id(b.get("id")) or not _valid_id(b.get("playerId")) or not _valid_amount(b.get("amount")):
            return jsonify({"error": "each buy-in needs id, playerId and a positive amount"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            # Same "is this playerId actually seated in this game" check as the single-
            # buy-in endpoint above (see its own comment) - checked for every entry up
            # front, before writing any of them, consistent with the all-or-nothing
            # transaction below.
            cur.execute("SELECT player_id FROM game_players WHERE game_id = %s", (game_id,))
            valid_player_ids = {r[0] for r in cur.fetchall()}
            for b in buyins:
                if b["playerId"] not in valid_player_ids:
                    conn.rollback()
                    return jsonify({"error": "player not in this game"}), 400
            # All-or-nothing: one transaction, committed once below.
            for b in buyins:
                cur.execute(
                    "INSERT INTO buyins (id, game_id, player_id, amount, ts) VALUES (%s,%s,%s,%s,now()) "
                    "ON CONFLICT (id) DO NOTHING",
                    (b["id"], game_id, b["playerId"], b["amount"]),
                )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True, "count": len(buyins)}), 201


@app.route("/api/v2/games/<game_id>/buyins/<buyin_id>", methods=["PATCH"])
def v2_update_buyin_amount(game_id, buyin_id):
    denied = _guard(game_id=game_id) or _money_denied(game_id)
    if denied:
        return denied
    # A "rebuy" before the game has started is folded into the player's entry instead
    # (the client asks first) - this raises the entry buy-in's amount in place, keeping
    # its id and time.
    body = request.get_json(silent=True) or {}
    try:
        amount = float(body.get("amount"))
    except (TypeError, ValueError):
        return jsonify({"error": "amount required"}), 400
    if amount <= 0:
        return jsonify({"error": "amount must be positive"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE buyins SET amount = %s WHERE id = %s AND game_id = %s", (amount, buyin_id, game_id))
            updated = cur.rowcount
            if updated:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    if not updated:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/buyins/<buyin_id>", methods=["DELETE"])
def v2_delete_buyin(game_id, buyin_id):
    denied = _guard(game_id=game_id) or _money_denied(game_id)
    if denied:
        return denied
    # The only single-buy-in mutation the client has is delete - there's no edit-in-place
    # for a buy-in (only for a cashout, see PUT cashouts below); correcting one is always
    # delete-then-re-add on the client side.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM buyins WHERE id = %s AND game_id = %s RETURNING player_id, amount, ts",
                        (buyin_id, game_id))
            gone = cur.fetchone()
            deleted = 1 if gone else 0
            if deleted:
                # The deleted buy-in itself, at its own time - so the timeline can still show
                # a cancelled rebuy where it happened (struck through), next to the
                # "buyin_deleted" line the client logs for a real cancellation. Shown only
                # when such a cancellation follows it (a delete-and-re-add correction has none).
                cur.execute(
                    "INSERT INTO game_events (id, game_id, ts, type, player_id, actor_name, amount) "
                    "VALUES (%s,%s,COALESCE(%s, now()),'buyin_was',%s,NULL,%s)",
                    (secrets.token_hex(8), game_id, gone[2], gone[0], gone[1]),
                )
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/cashouts/<player_id>", methods=["PUT"])
def v2_set_cashout(game_id, player_id):
    denied = _guard(game_id=game_id) or _money_denied(game_id, self_players=[player_id])
    if denied:
        return denied
    # Upsert - covers both a fresh cash-out (quickEnd/leave) and the edit-pencil on an
    # already-cashed-out player's amount. `chips` is optional and, when given, updates
    # live_chips in the same transaction (editCashout/quickEnd/leave all do this together
    # client-side today).
    body = request.get_json(silent=True) or {}
    amount, arranged_with, chips = body.get("amount"), body.get("arrangedWith"), body.get("chips")
    if amount is None:
        return jsonify({"error": "amount required"}), 400
    if not _valid_amount(amount, allow_zero=True):
        return jsonify({"error": "amount must be a number >= 0"}), 400
    if chips is not None and not _valid_amount(chips, allow_zero=True):
        return jsonify({"error": "chips must be a number >= 0"}), 400
    if arranged_with is not None and (not isinstance(arranged_with, list) or not all(_valid_id(x) for x in arranged_with)):
        return jsonify({"error": "arrangedWith must be a list of player ids"}), 400
    # how many of each chip they counted (chip id -> count), when counted by type; any other
    # change of the amount sends none and clears it
    chip_counts = body.get("chipCounts")
    if chip_counts is not None:
        if (not isinstance(chip_counts, dict) or len(chip_counts) > 30
                or not all(_valid_id(k) and isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= 100000 for k, v in chip_counts.items())):
            return jsonify({"error": "chipCounts must map chip ids to whole counts"}), 400
        chip_counts = {k: v for k, v in chip_counts.items() if v} or None
    with get_db() as conn:
        with conn.cursor() as cur:
            # Same "is this playerId actually seated in this game" check as the buy-in
            # endpoints above (see v2_add_buyin's own comment) - a cash-out for a player
            # nobody at the table ever had would unbalance the night the same way.
            cur.execute("SELECT 1 FROM game_players WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            if not cur.fetchone():
                conn.rollback()
                return jsonify({"error": "player not in this game"}), 400
            cur.execute(
                "INSERT INTO cashouts (game_id, player_id, amount, ts, arranged_with, chip_counts) "
                "VALUES (%s,%s,%s,now(),%s,%s) "
                "ON CONFLICT (game_id, player_id) DO UPDATE SET amount = EXCLUDED.amount, "
                "arranged_with = EXCLUDED.arranged_with, chip_counts = EXCLUDED.chip_counts RETURNING (xmax = 0)",
                (game_id, player_id, amount, Json(arranged_with or []), Json(chip_counts) if chip_counts else None),
            )
            fresh = cur.fetchone()[0]
            # Every time someone leaves is kept as an event too: the cashout row itself is
            # deleted when they come back to the table, so without this the timeline lost
            # each earlier exit ("חזר לשולחן" again and again with no "יצא" before it). An
            # edit of the amount updates the latest exit's amount instead of adding one.
            if fresh:
                cur.execute(
                    "INSERT INTO game_events (id, game_id, type, player_id, actor_name, amount) "
                    "VALUES (%s,%s,'cashed_out',%s,%s,%s)",
                    (secrets.token_hex(8), game_id, player_id, _caller().get("name"), amount),
                )
            else:
                cur.execute(
                    "UPDATE game_events SET amount = %s WHERE id = (SELECT id FROM game_events "
                    "WHERE game_id = %s AND player_id = %s AND type = 'cashed_out' ORDER BY ts DESC LIMIT 1)",
                    (amount, game_id, player_id),
                )
            if chips is not None:
                cur.execute(
                    "UPDATE games SET live_chips = live_chips || %s::jsonb, updated_at = now() WHERE id = %s",
                    (json.dumps({player_id: chips}), game_id),
                )
            else:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/stats/<player_id>", methods=["PUT"])
def v2_set_stats(game_id, player_id):
    """A statistics-only night: one player's total buy-in and what they ended with, saved
    together. The super admin for anyone, everyone else only for their own player."""
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    buyins, cashout = body.get("buyins"), body.get("cashout")
    if (not _valid_id(player_id) or not isinstance(buyins, list) or len(buyins) > 200
            or not all(_valid_amount(a) for a in buyins) or not _valid_amount(cashout, allow_zero=True)):
        return jsonify({"error": "buyins must be a list of positive numbers and cashout a number >= 0"}), 400
    caller = _caller()
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT community_id, game_type FROM games WHERE id = %s", (game_id,))
            row = cur.fetchone()
            if not row:
                conn.rollback()
                return jsonify({"error": "game not found"}), 404
            if row[1] != "stats":
                conn.rollback()
                return jsonify({"error": "not a statistics night"}), 400
            if not caller["is_super"] and player_id not in _rights(cur, caller, row[0], game_id)["my_players"]:
                conn.rollback()
                return _forbidden()
            cur.execute(
                "INSERT INTO game_players (game_id, player_id, name) VALUES (%s,%s,%s) "
                "ON CONFLICT (game_id, player_id) DO NOTHING",
                (game_id, player_id, body.get("name")),
            )
            cur.execute("DELETE FROM buyins WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            for amount in buyins:
                # the buy-ins count from when the night was opened
                cur.execute(
                    "INSERT INTO buyins (id, game_id, player_id, amount, ts, actor_name) "
                    "SELECT %s, id, %s, %s, COALESCE(created_at, now()), %s FROM games WHERE id = %s",
                    (secrets.token_hex(8), player_id, amount, body.get("actorName"), game_id),
                )
            # an edit keeps the time they left
            cur.execute(
                "INSERT INTO cashouts (game_id, player_id, amount, ts, arranged_with) VALUES (%s,%s,%s,now(),%s) "
                "ON CONFLICT (game_id, player_id) DO UPDATE SET amount = EXCLUDED.amount",
                (game_id, player_id, cashout, Json([])),
            )
            cur.execute("UPDATE games SET live_chips = live_chips || %s::jsonb, updated_at = now() WHERE id = %s",
                        (json.dumps({player_id: cashout}), game_id))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/cashouts/<player_id>", methods=["DELETE"])
def v2_delete_cashout(game_id, player_id):
    # Back to the table: a table admin or the player themself - with a treasurer tonight,
    # the treasurer or the player themself.
    if _game_treasurer(game_id):
        denied = _guard(game_id=game_id) or _money_denied(game_id, self_players=[player_id])
    else:
        denied = _guard(game_id=game_id, need="table_admin", players=[player_id])
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM cashouts WHERE game_id = %s AND player_id = %s", (game_id, player_id))
            deleted = cur.rowcount
            if deleted:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/live-chips", methods=["PATCH"])
def v2_update_live_chips(game_id):
    body = request.get_json(silent=True) or {}
    player_id, chips = body.get("playerId"), body.get("chips")
    if not _valid_id(player_id) or chips is None:
        return jsonify({"error": "playerId and chips required"}), 400
    denied = _guard(game_id=game_id, need="table_admin", players=[player_id])
    if denied:
        return denied
    if not _valid_amount(chips, allow_zero=True):
        return jsonify({"error": "chips must be a number >= 0"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE games SET live_chips = live_chips || %s::jsonb, updated_at = now() WHERE id = %s",
                (json.dumps({player_id: chips}), game_id),
            )
            updated = cur.rowcount
        conn.commit()
    if not updated:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


# ---------- Phase 5: write endpoints for the settlement/payments feature area ----------
# Smaller than Phases 3-4 by design - cashout upsert/delete and its optional
# arrangedWith already landed in Phase 4 (PUT /api/v2/games/:id/cashouts/:playerId
# already accepts an `arrangedWith` body field), so this phase only needed to add the two
# payment-record tables. All structural (add/delete by id), so no conflict token needed -
# same reasoning as buy-ins.
#
# One finding worth flagging rather than silently fixing: the client's own
# removeFromGame purges g.payboxPayments for the removed player but NOT g.playerPayments
# (confirmed via catalog - lines 3979-3998 filter payboxPayments only). Phase 4's
# v2_remove_game_player deliberately mirrors that exact (asymmetric) behavior rather than
# "fixing" it, since that's a pre-existing client bug independent of this migration, not
# something this phase should quietly change.


@app.route("/api/v2/games/<game_id>/paybox-payments", methods=["POST"])
def v2_add_paybox_payment(game_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    payment_id, player_id, amount = body.get("id"), body.get("playerId"), body.get("amount")
    if not payment_id or not player_id or amount is None:
        return jsonify({"error": "id, playerId and amount required"}), 400
    if not _valid_amount(amount):
        return jsonify({"error": "amount must be a positive number"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO paybox_payments (id, game_id, player_id, amount, ts) VALUES (%s,%s,%s,%s,now()) "
                "ON CONFLICT (id) DO NOTHING",
                (payment_id, game_id, player_id, amount),
            )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"id": payment_id}), 201


@app.route("/api/v2/games/<game_id>/paybox-payments/<payment_id>", methods=["DELETE"])
def v2_delete_paybox_payment(game_id, payment_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM paybox_payments WHERE id = %s AND game_id = %s", (payment_id, game_id)
            )
            deleted = cur.rowcount
            if deleted:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/player-payments", methods=["POST"])
def v2_add_player_payment(game_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    payment_id = body.get("id")
    from_player_id, to_player_id, amount = body.get("fromPlayerId"), body.get("toPlayerId"), body.get("amount")
    if not payment_id or not from_player_id or not to_player_id or amount is None:
        return jsonify({"error": "id, fromPlayerId, toPlayerId and amount required"}), 400
    if not _valid_amount(amount):
        return jsonify({"error": "amount must be a positive number"}), 400
    pay_app = body.get("app")
    if pay_app not in (None, "bit", "paybox"):
        return jsonify({"error": "app must be bit or paybox"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO player_payments (id, game_id, from_player_id, to_player_id, amount, ts, app) "
                "VALUES (%s,%s,%s,%s,%s,now(),%s) ON CONFLICT (id) DO NOTHING",
                (payment_id, game_id, from_player_id, to_player_id, amount, pay_app),
            )
            cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"id": payment_id}), 201


@app.route("/api/v2/games/<game_id>/player-payments/<payment_id>", methods=["PATCH"])
def v2_confirm_player_payment(game_id, payment_id):
    # The receiver's blue tick (or taking it back).
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    body = request.get_json(silent=True) or {}
    if not isinstance(body.get("confirmed"), bool):
        return jsonify({"error": "confirmed must be true or false"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE player_payments SET confirmed = %s WHERE id = %s AND game_id = %s",
                (body["confirmed"], payment_id, game_id),
            )
            updated = cur.rowcount
            if updated:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    if not updated:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/player-payments/<payment_id>", methods=["DELETE"])
def v2_delete_player_payment(game_id, payment_id):
    denied = _guard(game_id=game_id)
    if denied:
        return denied
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM player_payments WHERE id = %s AND game_id = %s", (payment_id, game_id)
            )
            deleted = cur.rowcount
            if deleted:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    if not deleted:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/v2/games/<game_id>/payments/player/<player_id>", methods=["DELETE"])
def v2_reset_player_payments(game_id, player_id):
    denied = _guard(game_id=game_id, need="table_admin", players=[player_id])
    if denied:
        return denied
    # The "return to game after cashout, reset payment" flow - clears every paybox
    # payment FROM this player and every player-payment where they're either side
    # (fromPlayerId or toPlayerId), matching data-confirm-return-reset-payment exactly
    # (unlike removeFromGame, this one IS symmetric on the client - see the section
    # comment above for the asymmetric case).
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM paybox_payments WHERE game_id = %s AND player_id = %s", (game_id, player_id)
            )
            paybox_deleted = cur.rowcount
            cur.execute(
                "DELETE FROM player_payments WHERE game_id = %s AND (from_player_id = %s OR to_player_id = %s)",
                (game_id, player_id, player_id),
            )
            player_deleted = cur.rowcount
            if paybox_deleted or player_deleted:
                cur.execute("UPDATE games SET updated_at = now() WHERE id = %s", (game_id,))
        conn.commit()
    return jsonify({"ok": True, "payboxDeleted": paybox_deleted, "playerPaymentsDeleted": player_deleted})


@app.route("/api/identity", methods=["GET"])
def get_identity():
    client_id = request.args.get("clientId", "")
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT data FROM identities WHERE client_id = %s", (client_id,))
            row = cur.fetchone()
        conn.commit()
    # Ids in their public form (see _pub) - the form the device sees itself in everywhere
    # else (createdBy, a player's clientId). publicClientId: this device's own id's.
    data = _json_or_empty(row[0]) if row else {"name": None}
    data["id"] = _pub(data.get("id") or client_id)
    data["publicClientId"] = _pub(client_id)
    return jsonify(data)


@app.route("/api/identity", methods=["POST"])
def save_identity():
    client_id = request.args.get("clientId", "").strip()[:128]
    if not client_id or client_id.startswith(_PUB_PREFIX):
        return jsonify({"error": "clientId required"}), 400
    parsed = _json_or_empty(request.get_data(as_text=True))
    # Its id is stored as the real one, and only an id this device already is (its own,
    # its account's, the one it had) - never someone else's (see _load_caller_identity).
    parsed.pop("publicClientId", None)
    parsed["id"] = _own_id(_caller_for(client_id), parsed.get("id")) or client_id
    data = json.dumps(parsed)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO identities (client_id, data) VALUES (%s, %s) "
                "ON CONFLICT (client_id) DO UPDATE SET data = EXCLUDED.data",
                (client_id, data),
            )
        conn.commit()
    # Its clubs may have just changed (a new club player) - don't serve the old ones for
    # the next _CALLER_CACHE_SECONDS.
    _forget_caller(client_id)
    return jsonify({"ok": True})


@app.route("/api/photos", methods=["POST"])
def upload_photo():
    # Photos (avatars, chip-count photos) used to live inline in shared_state's JSON
    # blob, so every one of them was re-sent on every single save/load of the whole
    # app - a buy-in that changes a few bytes of real data still had to transfer every
    # player's photo along with it. Storing them here instead, referenced by id, means
    # routine saves carry just that id (a short string) and browsers fetch/cache each
    # photo once via GET below instead of redownloading it on every poll.
    data_url = request.get_data(as_text=True)
    if not DATA_URL_RE.match(data_url):
        return jsonify({"error": "unsupported image data"}), 400
    # Content-hash id: uploading the same bytes twice (e.g. two players picking the same
    # built-in-style custom avatar) reuses the same row instead of storing it twice, and
    # makes this endpoint naturally idempotent - migrating existing photos can be re-run
    # safely if it's ever interrupted partway through.
    photo_id = hashlib.sha256(data_url.encode("utf-8")).hexdigest()[:24]
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO photos (id, data) VALUES (%s, %s) ON CONFLICT (id) DO NOTHING",
                (photo_id, data_url),
            )
        conn.commit()
    return jsonify({"id": photo_id})


# Bounded LRU (by total bytes) - the old plain dict kept every photo ever served in memory
# forever, which on a 512MB instance is a slow memory leak that ends in an OOM restart.
_photo_cache = OrderedDict()
_photo_cache_bytes = 0
_PHOTO_CACHE_MAX_BYTES = 64 * 1024 * 1024
_photo_cache_lock = threading.Lock()


def _photo_cache_get(photo_id):
    with _photo_cache_lock:
        item = _photo_cache.get(photo_id)
        if item is not None:
            _photo_cache.move_to_end(photo_id)
        return item


def _photo_cache_put(photo_id, item):
    global _photo_cache_bytes
    size = len(item[1])
    if size > _PHOTO_CACHE_MAX_BYTES // 4:
        return  # one huge photo shouldn't evict everything else
    with _photo_cache_lock:
        if photo_id in _photo_cache:
            return
        _photo_cache[photo_id] = item
        _photo_cache_bytes += size
        while _photo_cache_bytes > _PHOTO_CACHE_MAX_BYTES and _photo_cache:
            _, (_, raw) = _photo_cache.popitem(last=False)
            _photo_cache_bytes -= len(raw)


@app.route("/api/photos/<photo_id>")
def get_photo(photo_id):
    # In-process cache, keyed by the same content-hash id upload_photo already uses - safe
    # to keep forever for the identical reason the Cache-Control header below is safe to
    # (same id always means same bytes). Every avatar in the picker (60+ of them) fetches
    # from this endpoint once each on a cold browser cache, and each of those used to be
    # its own full DB round trip - fine individually, but the avatar picker's own prefetch
    # (see index.html's prefetchAvatars) fires all of them together, and the connection
    # pool (10 max) queues the rest, reported live as slow avatar loading. This cache means
    # only the very FIRST request for a given photo, from anyone, ever hits the DB again.
    cached = _photo_cache_get(photo_id)
    if cached is None:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT data FROM photos WHERE id = %s", (photo_id,))
                row = cur.fetchone()
            conn.commit()
        if not row:
            return jsonify({"error": "not found"}), 404
        match = DATA_URL_RE.match(row[0])
        if not match:
            return jsonify({"error": "corrupt photo data"}), 500
        media_type, b64data = match.group(1), match.group(2)
        cached = (media_type, base64.b64decode(b64data))
        _photo_cache_put(photo_id, cached)
    media_type, raw = cached
    response = Response(raw, mimetype=media_type)
    # id is a content hash (see upload_photo) - the same id always means the same bytes,
    # so this is safe to cache forever; a changed photo gets a new id/URL rather than
    # ever overwriting this one.
    response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    return response


def _get_account(email):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT data FROM accounts WHERE email = %s", (email,))
            row = cur.fetchone()
        conn.commit()
    return json.loads(row[0]) if row else None


def _default_account(email):
    return {
        "name": None,
        "photo": None,
        "phone": None,
        "role": "superAdmin" if email == SUPER_ADMIN_EMAIL else "user",
        "myPlayers": {},
        "playerId": None,
    }


def _local_id(body):
    """The id this device knew itself by before logging in (body localId) - only when it is
    really one of the device's own (body clientId), never someone else's to take over."""
    return _own_id(_caller_for(str(body.get("clientId", ""))), str(body.get("localId", "")).strip())


def _account_out(account):
    # The account as sent to its own devices - playerId as its public stand-in (see _pub).
    return {**account, "playerId": _pub(account.get("playerId"))}


def _claim_player_id(account, local_id):
    # The canonical player identity (roster/buy-in linking) shared by every device on
    # this account - before this, each device kept its own random local id, so logging
    # into the same account from a second device (or after localStorage got cleared)
    # silently split one person into two different roster players. Claimed once by
    # whichever device syncs first; every other device just adopts the same value.
    if not account.get("playerId") and local_id:
        account["playerId"] = local_id
    return account


def _save_account(email, account):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO accounts (email, data) VALUES (%s, %s) "
                "ON CONFLICT (email) DO UPDATE SET data = EXCLUDED.data",
                (email, json.dumps(account)),
            )
        conn.commit()


def _get_setting(key, default=False):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT value FROM app_settings WHERE key = %s", (key,))
            row = cur.fetchone()
        conn.commit()
    return (row[0] == "true") if row else default


def _set_setting(key, value):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO app_settings (key, value) VALUES (%s, %s) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                (key, "true" if value else "false"),
            )
        conn.commit()


def _trusted_email(client_id):
    if not client_id:
        return None
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT email FROM trusted_devices WHERE client_id = %s", (client_id,))
            row = cur.fetchone()
        conn.commit()
    return row[0] if row else None


def _send_login_code_email(email, code):
    if not BREVO_API_KEY:
        raise RuntimeError("BREVO_API_KEY not configured")
    payload = json.dumps({
        # Must be a sender verified in the Brevo account - an unverified/made-up address
        # is silently never delivered (no bounce, no event logged) rather than rejected.
        "sender": {"name": "Poker Manager", "email": "Poker.Manager44@gmail.com"},
        "to": [{"email": email}],
        "subject": f"קוד הכניסה שלך: {code}",
        "htmlContent": (
            f"<div dir='rtl' style='font-family:sans-serif;font-size:16px;'>"
            f"קוד הכניסה שלך ל-Poker Manager:<br>"
            f"<b style='font-size:28px;letter-spacing:4px;'>{code}</b><br>"
            f"בתוקף ל-{LOGIN_CODE_TTL_MINUTES} דקות.</div>"
        ),
    }).encode("utf-8")
    req = urllib.request.Request(
        "https://api.brevo.com/v3/smtp/email",
        data=payload,
        method="POST",
        headers={"api-key": BREVO_API_KEY, "Content-Type": "application/json", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        resp.read()


@app.route("/api/auth/request-code", methods=["POST"])
def request_login_code():
    body = request.get_json(silent=True) or {}
    email = str(body.get("email", "")).strip().lower()
    if not EMAIL_RE.match(email):
        return jsonify({"error": "invalid email"}), 400
    code = f"{secrets.randbelow(1000000):06d}"
    expires_at = datetime.utcnow() + timedelta(minutes=LOGIN_CODE_TTL_MINUTES)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO login_codes (email, code, expires_at) VALUES (%s, %s, %s) "
                "ON CONFLICT (email) DO UPDATE SET code = EXCLUDED.code, expires_at = EXCLUDED.expires_at",
                (email, code, expires_at),
            )
        conn.commit()
    try:
        _send_login_code_email(email, code)
    except (urllib.error.URLError, RuntimeError) as e:
        return jsonify({"error": f"failed to send email: {e}"}), 502
    return jsonify({"ok": True})


@app.route("/api/auth/check-email")
def check_email():
    # Read-only, no side effects - lets the client ask "does this email already have a
    # device linked?" before ever sending a code, so it can offer "add this device" vs
    # "replace the existing one" up front instead of surprising the user after the fact.
    email = str(request.args.get("email", "")).strip().lower()
    if not EMAIL_RE.match(email):
        return jsonify({"error": "invalid email"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM trusted_devices WHERE email = %s LIMIT 1", (email,))
            has_device = cur.fetchone() is not None
        conn.commit()
    return jsonify({"hasDevice": has_device})


@app.route("/api/auth/pre-register", methods=["POST"])
def pre_register_account():
    # Lets someone seating a new permanent player (see pickSeat's own comment) claim an
    # account for them by email in advance, rather than waiting for that person to log in
    # themselves first - the account this creates already has playerId set, so
    # _claim_player_id leaves it alone the first time they actually do log in with this
    # email, landing them on the exact roster entry created alongside this call instead of
    # a fresh, disconnected one. Refuses outright if the email is already registered at
    # all (not just device-linked, unlike check-email above) - this is meant for a genuinely
    # new person, not a way to silently overwrite an existing account's own name/identity.
    body = request.get_json(silent=True) or {}
    email = str(body.get("email", "")).strip().lower()
    name = str(body.get("name", "")).strip()
    player_id = str(body.get("playerId", "")).strip()
    if not EMAIL_RE.match(email) or not name or not player_id:
        return jsonify({"error": "email, name and playerId required"}), 400
    # Only for a club player nobody has yet (unlinked, or linked just to its own id), by
    # someone who plays in that club - not a way to tie a stranger's email to any player.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT community_id, client_id FROM roster_players WHERE id = %s", (player_id,))
            rows = cur.fetchall()
        conn.commit()
    if not rows or any(c and c != player_id for _, c in rows):
        return _forbidden()
    if any(_guard(community_id=community_id) for community_id, _ in rows):
        return _forbidden()
    if _get_account(email) is not None:
        return jsonify({"error": "already registered"}), 409
    account = _default_account(email)
    account["name"] = name
    account["playerId"] = player_id
    _save_account(email, account)
    return jsonify({"ok": True})


# A long-lived, server-set cookie holding this device's id - a backup for when the browser
# wipes localStorage (iOS Safari does that to sites not added to the home screen after 7
# days without a visit; "clear site data" does it too), which used to turn a logged-in
# phone into a brand-new, logged-out device. Server-set HttpOnly cookies aren't subject to
# Safari's 7-day cap on script-written storage. See auth_session for the recovery.
_DEVICE_COOKIE = "pm_device"


def _with_device_cookie(response, client_id):
    if client_id:
        secure = request.is_secure or request.headers.get("X-Forwarded-Proto", "") == "https"
        response.set_cookie(_DEVICE_COOKIE, client_id, max_age=10 * 365 * 24 * 3600,
                            httponly=True, samesite="Lax", secure=secure)
    return response


@app.route("/api/auth/verify-code", methods=["POST"])
def verify_login_code():
    body = request.get_json(silent=True) or {}
    email = str(body.get("email", "")).strip().lower()
    code = str(body.get("code", "")).strip()
    client_id = str(body.get("clientId", "")).strip()
    local_id = _local_id(body)
    # Only meaningful once the code itself has been verified below - a device choice
    # made at the email step is just intent until then, never acted on early.
    replace_existing = bool(body.get("replace"))
    if not email or not code or not client_id:
        return jsonify({"error": "missing email/code/clientId"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT code, expires_at FROM login_codes WHERE email = %s", (email,))
            row = cur.fetchone()
            if not row or row[0] != code or row[1] < datetime.utcnow():
                conn.commit()
                return jsonify({"error": "invalid or expired code"}), 400
            cur.execute("DELETE FROM login_codes WHERE email = %s", (email,))
            # replace_existing is accepted for compatibility with older clients but no
            # longer logs the person's OTHER devices out: one person routinely has several
            # "devices" (the home-screen app, the regular browser, WhatsApp's in-app
            # browser for an invite link), and kicking the others on every login made them
            # ping-pong - each place logging the previous one out, so everyone kept being
            # asked to log in again.
            cur.execute(
                "INSERT INTO trusted_devices (client_id, email) VALUES (%s, %s) "
                "ON CONFLICT (client_id) DO UPDATE SET email = EXCLUDED.email",
                (client_id, email),
            )
        conn.commit()
    account = _get_account(email) or _default_account(email)
    _claim_player_id(account, local_id)
    _save_account(email, account)
    _forget_caller(client_id)
    return _with_device_cookie(jsonify({"email": email, **_account_out(account), **_passkey_fields(email)}), client_id)


@app.route("/api/auth/quick-login", methods=["POST"])
def quick_login():
    # Two independent ways in here, either is enough:
    #  - The email is brand new (no trusted_devices row at all) - nobody's claimed this
    #    identity yet, so there's nothing a code would protect. Always allowed, no
    #    setting needed.
    #  - The email already exists (including the super admin's own) - refused (falls
    #    back to a real code) unless a super admin has explicitly turned "חייב קוד אימות
    #    לאימייל קיים" OFF. Defaults to on (secure) if never set.
    body = request.get_json(silent=True) or {}
    email = str(body.get("email", "")).strip().lower()
    client_id = str(body.get("clientId", "")).strip()
    local_id = _local_id(body)
    replace_existing = bool(body.get("replace"))
    if not EMAIL_RE.match(email) or not client_id:
        return jsonify({"error": "invalid email/clientId"}), 400
    # Read before taking our own connection - _get_setting opens its own, and holding one
    # while waiting for a second can deadlock the pool under load.
    require_verify = _get_setting("require_verify_existing_email", True)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM trusted_devices WHERE email = %s LIMIT 1", (email,))
            already_registered = cur.fetchone() is not None
            if already_registered and require_verify:
                conn.commit()
                return jsonify({"error": "already registered"}), 409
            # replace_existing no longer logs other devices out - see verify_login_code.
            cur.execute(
                "INSERT INTO trusted_devices (client_id, email) VALUES (%s, %s) "
                "ON CONFLICT (client_id) DO UPDATE SET email = EXCLUDED.email",
                (client_id, email),
            )
        conn.commit()
    account = _get_account(email) or _default_account(email)
    _claim_player_id(account, local_id)
    _save_account(email, account)
    _forget_caller(client_id)
    return _with_device_cookie(jsonify({"email": email, **_account_out(account), **_passkey_fields(email)}), client_id)


@app.route("/api/auth/name-signup", methods=["POST"])
def name_signup():
    # Entering with just a first and last name: this device gets an account of its own
    # (keyed "nm:<random>", no email, no fingerprint - like a passkey-only account, so the
    # admin list shows it and an email can be added later), instead of staying a purely
    # local identity. A device that already has an account just gets that one back.
    body = request.get_json(silent=True) or {}
    client_id = str(body.get("clientId", "")).strip()
    name = " ".join(str(body.get("name", "")).split())[:60]
    local_id = _local_id(body)
    if not client_id or not name:
        return jsonify({"error": "missing clientId/name"}), 400
    existing = _trusted_email(client_id)
    if existing:
        account = _get_account(existing) or _default_account(existing)
        return _with_device_cookie(jsonify({"email": existing, **_account_out(account), **_passkey_fields(existing)}), client_id)
    key = "nm:" + secrets.token_hex(12)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO trusted_devices (client_id, email) VALUES (%s, %s) "
                "ON CONFLICT (client_id) DO UPDATE SET email = EXCLUDED.email",
                (client_id, key),
            )
        conn.commit()
    account = _default_account(key)
    account["name"] = name
    _claim_player_id(account, local_id)
    _save_account(key, account)
    _forget_caller(client_id)
    return _with_device_cookie(jsonify({"email": key, **_account_out(account), **_passkey_fields(key)}), client_id)


@app.route("/api/auth/settings")
def get_auth_settings():
    return jsonify({
        "requireVerifyExistingEmail": _get_setting("require_verify_existing_email", True),
        "requireVerifyBeforeAdminSettings": _get_setting("require_verify_before_admin_settings", False),
    })


@app.route("/api/auth/settings", methods=["POST"])
def set_auth_settings():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    body = request.get_json(silent=True) or {}
    if "requireVerifyExistingEmail" in body:
        _set_setting("require_verify_existing_email", bool(body["requireVerifyExistingEmail"]))
    if "requireVerifyBeforeAdminSettings" in body:
        _set_setting("require_verify_before_admin_settings", bool(body["requireVerifyBeforeAdminSettings"]))
    return jsonify({"ok": True})


TRANSFER_TOKEN_TTL_SECONDS = 120


@app.route("/api/auth/transfer-token", methods=["POST"])
def create_transfer_token():
    # Installing the app from Samsung Internet sends the page over to Chrome (Samsung's own
    # install gets blocked by Play Protect), and Chrome has none of this browser's storage -
    # without this the person had to type their email again. The token rides in that link,
    # works once, and only for TRANSFER_TOKEN_TTL_SECONDS. Issued only to a logged-in device;
    # the clientId is already this device's credential, so this hands over nothing new.
    body = request.get_json(silent=True) or {}
    client_id = str(body.get("clientId", "")).strip()
    if not _trusted_email(client_id):
        return jsonify({"error": "not logged in"}), 403
    token = secrets.token_urlsafe(24)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM device_transfers WHERE expires_at < %s", (datetime.utcnow(),))
            cur.execute(
                "INSERT INTO device_transfers (token, client_id, expires_at) VALUES (%s, %s, %s)",
                (token, client_id, datetime.utcnow() + timedelta(seconds=TRANSFER_TOKEN_TTL_SECONDS)),
            )
        conn.commit()
    return jsonify({"token": token})


def _redeem_transfer_token(token):
    if not token:
        return None
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM device_transfers WHERE token = %s RETURNING client_id, expires_at", (token,)
            )
            row = cur.fetchone()
        conn.commit()
    if not row or row[1] < datetime.utcnow():
        return None
    return row[0]


@app.route("/api/auth/session")
def auth_session():
    client_id = request.args.get("clientId", "")
    email = _trusted_email(client_id)
    restored_client_id = None
    if not email:
        # A one-time hand-off from another browser on this phone (see create_transfer_token)
        # - same restore path as the device cookie below.
        transferred_id = _redeem_transfer_token(request.args.get("transfer", ""))
        if transferred_id and transferred_id != client_id:
            email = _trusted_email(transferred_id)
            if email:
                restored_client_id = transferred_id
    if not email:
        # This device's localStorage id isn't a logged-in device - but if the browser
        # still has our cookie from an earlier login, the device itself is known: hand its
        # real id back so the client can restore it instead of asking to log in again.
        cookie_id = request.cookies.get(_DEVICE_COOKIE, "")
        if cookie_id and cookie_id != client_id:
            email = _trusted_email(cookie_id)
            if email:
                restored_client_id = cookie_id
    if not email:
        return jsonify({"loggedIn": False})
    account = _get_account(email) or _default_account(email)
    body = {"loggedIn": True, "email": email, **_account_out(account), **_passkey_fields(email)}
    if restored_client_id:
        body["restoredClientId"] = restored_client_id
    # Refreshes the cookie for devices that logged in before it existed.
    return _with_device_cookie(jsonify(body), restored_client_id or client_id)


# ---------- Passkeys ----------
# Phase 1: a backup login for an existing (email) account. Registering needs a device that
# is already logged in; logging in with one does exactly what a verified email code does
# (trusts this device for that account). The passkey is bound to the hostname it was
# created on (the RP ID), so it only works on that same address.
PASSKEY_CHALLENGE_TTL_SECONDS = 300


def _passkey_rp():
    host = request.host.split(":")[0]
    proto = request.headers.get("X-Forwarded-Proto", "").split(",")[0].strip() or request.scheme
    return host, f"{proto}://{request.host}"


def _user_handle(key):
    return hashlib.sha256(("pm-user:" + key).encode()).digest()


def _passkey_handles(email):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT user_handle FROM passkeys WHERE email = %s", (email,))
            rows = cur.fetchall()
        conn.commit()
    # Rows from before user_handle was stored were all registered under this same key.
    return sorted({r[0] or bytes_to_base64url(_user_handle(email)) for r in rows}) if webauthn else []


def _passkey_fields(email):
    handles = _passkey_handles(email)
    return {"hasPasskey": bool(handles), "passkeyUserIds": handles}


def _store_challenge(challenge, email=None):
    challenge_id = secrets.token_urlsafe(18)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM passkey_challenges WHERE expires_at < %s", (datetime.utcnow(),))
            cur.execute(
                "INSERT INTO passkey_challenges (id, challenge, email, expires_at) VALUES (%s, %s, %s, %s)",
                (challenge_id, bytes_to_base64url(challenge), email,
                 datetime.utcnow() + timedelta(seconds=PASSKEY_CHALLENGE_TTL_SECONDS)),
            )
        conn.commit()
    return challenge_id


def _take_challenge(challenge_id):
    # Single use: deleted on read whether or not the verification that follows succeeds.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM passkey_challenges WHERE id = %s RETURNING challenge, email, expires_at",
                (challenge_id or "",),
            )
            row = cur.fetchone()
        conn.commit()
    if not row or row[2] < datetime.utcnow():
        return None, None
    return base64url_to_bytes(row[0]), row[1]


def _passkey_unavailable():
    return jsonify({"error": "passkeys unavailable"}), 503


@app.route("/api/auth/passkey/register-options", methods=["POST"])
def passkey_register_options():
    if webauthn is None:
        return _passkey_unavailable()
    body = request.get_json(silent=True) or {}
    email = _trusted_email(str(body.get("clientId", "")).strip())
    if not email:
        return jsonify({"error": "not logged in"}), 403
    account = _get_account(email) or {}
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT credential_id FROM passkeys WHERE email = %s", (email,))
            existing = [r[0] for r in cur.fetchall()]
        conn.commit()
    rp_id, _ = _passkey_rp()
    options = webauthn.generate_registration_options(
        rp_id=rp_id,
        rp_name="Poker Manager",
        # An opaque, stable handle per account - not the email itself.
        user_id=_user_handle(email),
        user_name=email,
        user_display_name=account.get("name") or email,
        authenticator_selection=AuthenticatorSelectionCriteria(
            resident_key=ResidentKeyRequirement.REQUIRED,
            user_verification=UserVerificationRequirement.PREFERRED,
        ),
        exclude_credentials=[PublicKeyCredentialDescriptor(id=base64url_to_bytes(c)) for c in existing],
    )
    challenge_id = _store_challenge(options.challenge, email)
    return jsonify({"challengeId": challenge_id, "options": json.loads(webauthn.options_to_json(options))})


@app.route("/api/auth/passkey/register-verify", methods=["POST"])
def passkey_register_verify():
    if webauthn is None:
        return _passkey_unavailable()
    body = request.get_json(silent=True) or {}
    email = _trusted_email(str(body.get("clientId", "")).strip())
    if not email:
        return jsonify({"error": "not logged in"}), 403
    challenge, challenge_email = _take_challenge(body.get("challengeId"))
    if not challenge or challenge_email != email:
        return jsonify({"error": "expired"}), 400
    rp_id, origin = _passkey_rp()
    try:
        verified = webauthn.verify_registration_response(
            credential=body.get("credential"),
            expected_challenge=challenge,
            expected_rp_id=rp_id,
            expected_origin=origin,
        )
    except Exception as e:
        return jsonify({"error": "verification failed", "detail": str(e)}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO passkeys (credential_id, email, public_key, sign_count, user_handle) VALUES (%s, %s, %s, %s, %s) "
                "ON CONFLICT (credential_id) DO UPDATE SET email = EXCLUDED.email, "
                "public_key = EXCLUDED.public_key, sign_count = EXCLUDED.sign_count, user_handle = EXCLUDED.user_handle",
                (bytes_to_base64url(verified.credential_id), email,
                 bytes_to_base64url(verified.credential_public_key), verified.sign_count,
                 bytes_to_base64url(_user_handle(email))),
            )
        conn.commit()
    return jsonify({"ok": True, **_passkey_fields(email)})


@app.route("/api/auth/passkey/login-options", methods=["POST"])
def passkey_login_options():
    if webauthn is None:
        return _passkey_unavailable()
    rp_id, _ = _passkey_rp()
    # No allowCredentials: the phone offers whichever passkey it holds for this site.
    options = webauthn.generate_authentication_options(
        rp_id=rp_id, user_verification=UserVerificationRequirement.PREFERRED,
    )
    challenge_id = _store_challenge(options.challenge)
    return jsonify({"challengeId": challenge_id, "options": json.loads(webauthn.options_to_json(options))})


@app.route("/api/auth/passkey/login-verify", methods=["POST"])
def passkey_login_verify():
    if webauthn is None:
        return _passkey_unavailable()
    body = request.get_json(silent=True) or {}
    client_id = str(body.get("clientId", "")).strip()
    local_id = _local_id(body)
    credential = body.get("credential") or {}
    if not client_id or not isinstance(credential, dict):
        return jsonify({"error": "missing clientId/credential"}), 400
    challenge, _ = _take_challenge(body.get("challengeId"))
    if not challenge:
        return jsonify({"error": "expired"}), 400
    credential_id = str(credential.get("id", ""))
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT email, public_key, sign_count FROM passkeys WHERE credential_id = %s", (credential_id,))
            row = cur.fetchone()
        conn.commit()
    if not row:
        return jsonify({"error": "unknown passkey"}), 404
    email, public_key, sign_count = row
    rp_id, origin = _passkey_rp()
    try:
        verified = webauthn.verify_authentication_response(
            credential=credential,
            expected_challenge=challenge,
            expected_rp_id=rp_id,
            expected_origin=origin,
            credential_public_key=base64url_to_bytes(public_key),
            credential_current_sign_count=sign_count,
        )
    except Exception as e:
        return jsonify({"error": "verification failed", "detail": str(e)}), 400
    # Same outcome as a verified email code (see verify_login_code).
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE passkeys SET sign_count = %s WHERE credential_id = %s",
                        (verified.new_sign_count, credential_id))
            cur.execute(
                "INSERT INTO trusted_devices (client_id, email) VALUES (%s, %s) "
                "ON CONFLICT (client_id) DO UPDATE SET email = EXCLUDED.email",
                (client_id, email),
            )
        conn.commit()
    account = _get_account(email) or _default_account(email)
    _claim_player_id(account, local_id)
    _save_account(email, account)
    _forget_caller(client_id)
    return _with_device_cookie(jsonify({"email": email, **_account_out(account), **_passkey_fields(email)}), client_id)


# ---------- Passkey-only accounts (phase 2) ----------
# A new player can sign up with just a fingerprint. The account still lives in the same
# email-keyed tables, under an internal key with no "@" ("pk:" + random hex, lowercase so
# the lower()-ing endpoints like set-role/delete-account still match it) - so "has a real
# email" is simply "@" in the key, and no login code can ever be sent to it (EMAIL_RE).
# Adding a real email later (verified by code) re-keys the account in place.
def _is_passkey_only(key):
    return bool(key) and "@" not in key


@app.route("/api/auth/passkey/signup-options", methods=["POST"])
def passkey_signup_options():
    if webauthn is None:
        return _passkey_unavailable()
    body = request.get_json(silent=True) or {}
    # The name the phone shows for this passkey in its account picker - asked for before
    # the fingerprint so two accounts on one phone aren't both just "Poker Manager".
    label = " ".join(str(body.get("name", "")).split())[:40] or "Poker Manager"
    key = "pk:" + secrets.token_hex(12)
    rp_id, _ = _passkey_rp()
    options = webauthn.generate_registration_options(
        rp_id=rp_id,
        rp_name="Poker Manager",
        user_id=_user_handle(key),
        user_name=label,
        user_display_name=label,
        authenticator_selection=AuthenticatorSelectionCriteria(
            resident_key=ResidentKeyRequirement.REQUIRED,
            user_verification=UserVerificationRequirement.PREFERRED,
        ),
    )
    challenge_id = _store_challenge(options.challenge, key)
    return jsonify({"challengeId": challenge_id, "options": json.loads(webauthn.options_to_json(options))})


@app.route("/api/auth/passkey/signup-verify", methods=["POST"])
def passkey_signup_verify():
    if webauthn is None:
        return _passkey_unavailable()
    body = request.get_json(silent=True) or {}
    client_id = str(body.get("clientId", "")).strip()
    local_id = _local_id(body)
    if not client_id:
        return jsonify({"error": "missing clientId"}), 400
    challenge, key = _take_challenge(body.get("challengeId"))
    if not challenge or not _is_passkey_only(key):
        return jsonify({"error": "expired"}), 400
    rp_id, origin = _passkey_rp()
    try:
        verified = webauthn.verify_registration_response(
            credential=body.get("credential"),
            expected_challenge=challenge,
            expected_rp_id=rp_id,
            expected_origin=origin,
        )
    except Exception as e:
        return jsonify({"error": "verification failed", "detail": str(e)}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO passkeys (credential_id, email, public_key, sign_count, user_handle) VALUES (%s, %s, %s, %s, %s)",
                (bytes_to_base64url(verified.credential_id), key,
                 bytes_to_base64url(verified.credential_public_key), verified.sign_count,
                 bytes_to_base64url(_user_handle(key))),
            )
            cur.execute(
                "INSERT INTO trusted_devices (client_id, email) VALUES (%s, %s) "
                "ON CONFLICT (client_id) DO UPDATE SET email = EXCLUDED.email",
                (client_id, key),
            )
        conn.commit()
    account = _default_account(key)
    _claim_player_id(account, local_id)
    _save_account(key, account)
    _forget_caller(client_id)
    return _with_device_cookie(jsonify({"email": key, **_account_out(account), **_passkey_fields(key)}), client_id)


def _email_taken(email):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM accounts WHERE email = %s UNION SELECT 1 FROM trusted_devices WHERE email = %s LIMIT 1",
                (email, email),
            )
            row = cur.fetchone()
        conn.commit()
    return row is not None


@app.route("/api/auth/add-email/request", methods=["POST"])
def add_email_request():
    # Step 1 of "הוסף אימייל כגיבוי": only for a passkey-only account, and only for an
    # address no other account uses (two people's histories are never merged here).
    body = request.get_json(silent=True) or {}
    key = _trusted_email(str(body.get("clientId", "")).strip())
    email = str(body.get("email", "")).strip().lower()
    if not _is_passkey_only(key):
        return jsonify({"error": "not a passkey-only account"}), 403
    if not EMAIL_RE.match(email):
        return jsonify({"error": "invalid email"}), 400
    if _email_taken(email):
        return jsonify({"error": "email taken"}), 409
    # Same switch as quick-login: with "חייב קוד אימות" turned off in the admin setup, the
    # address is attached right away with no code (it's unused by anyone - checked above).
    if email != SUPER_ADMIN_EMAIL and not _get_setting("require_verify_existing_email", True):
        client_id = str(body.get("clientId", "")).strip()
        return _rekey_account(key, email, client_id)
    return request_login_code()


@app.route("/api/auth/add-email/verify", methods=["POST"])
def add_email_verify():
    body = request.get_json(silent=True) or {}
    client_id = str(body.get("clientId", "")).strip()
    key = _trusted_email(client_id)
    email = str(body.get("email", "")).strip().lower()
    code = str(body.get("code", "")).strip()
    if not _is_passkey_only(key):
        return jsonify({"error": "not a passkey-only account"}), 403
    if not EMAIL_RE.match(email) or not code:
        return jsonify({"error": "missing email/code"}), 400
    if _email_taken(email):
        return jsonify({"error": "email taken"}), 409
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT code, expires_at FROM login_codes WHERE email = %s", (email,))
            row = cur.fetchone()
            if not row or row[0] != code or row[1] < datetime.utcnow():
                conn.commit()
                return jsonify({"error": "invalid or expired code"}), 400
            cur.execute("DELETE FROM login_codes WHERE email = %s", (email,))
        conn.commit()
    return _rekey_account(key, email, client_id)


def _rekey_account(key, email, client_id):
    # Re-key in place, all in one transaction: same account data, devices and passkeys,
    # now under the real address.
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE accounts SET email = %s WHERE email = %s", (email, key))
            cur.execute("UPDATE trusted_devices SET email = %s WHERE email = %s", (email, key))
            cur.execute("UPDATE passkeys SET email = %s WHERE email = %s", (email, key))
        conn.commit()
    account = _get_account(email) or _default_account(email)
    if email == SUPER_ADMIN_EMAIL and account.get("role") != "superAdmin":
        account["role"] = "superAdmin"
        _save_account(email, account)
    _forget_caller(client_id)
    return jsonify({"email": email, **_account_out(account), **_passkey_fields(email)})


@app.route("/api/auth/claim-player-id", methods=["POST"])
def claim_player_id():
    # Called only when the session response came back without a playerId yet (a brand
    # new account, or one that predates this field) - claims this device's own local id
    # as the account's shared one, or returns whichever id another device already won.
    body = request.get_json(silent=True) or {}
    email = _trusted_email(str(body.get("clientId", "")).strip())
    if not email:
        return jsonify({"error": "not logged in"}), 401
    local_id = _local_id(body)
    account = _get_account(email) or _default_account(email)
    _claim_player_id(account, local_id)
    _save_account(email, account)
    return jsonify({"playerId": _pub(account.get("playerId"))})


@app.route("/api/auth/account", methods=["POST"])
def update_account():
    email = _trusted_email(request.args.get("clientId", ""))
    if not email:
        return jsonify({"error": "not logged in"}), 401
    updates = request.get_json(silent=True) or {}
    account = _get_account(email) or _default_account(email)
    # role is deliberately not settable here - see set_account_role, which is the only
    # path allowed to change it, and checks the requester is themselves a super admin.
    for key in ("name", "photo", "phone", "myPlayers"):
        if key in updates:
            account[key] = updates[key]
    # The chosen look (כהה / חול / כחול) follows the person to every browser they log in
    # from - an invite link opens in WhatsApp's or another browser with its own storage.
    if updates.get("theme") in ("dark", "sand", "blue"):
        account["theme"] = updates["theme"]
    _save_account(email, account)
    return jsonify({"email": email, **_account_out(account)})


@app.route("/api/auth/set-role", methods=["POST"])
def set_account_role():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    body = request.get_json(silent=True) or {}
    target_email = str(body.get("email", "")).strip().lower()
    new_role = body.get("role")
    if new_role not in ("user", "superAdmin") or not target_email:
        return jsonify({"error": "invalid request"}), 400
    target_account = _get_account(target_email) or _default_account(target_email)
    target_account["role"] = new_role
    _save_account(target_email, target_account)
    return jsonify({"ok": True})


def _require_super_admin(client_id):
    """Returns (True, None) if this device belongs to a super admin, else (False, error_response)."""
    email = _trusted_email(client_id)
    if not email:
        return False, (jsonify({"error": "not logged in"}), 401)
    account = _get_account(email) or _default_account(email)
    if account.get("role") != "superAdmin":
        return False, (jsonify({"error": "forbidden"}), 403)
    return True, None


@app.route("/api/auth/accounts")
def list_accounts():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT email, data FROM accounts ORDER BY email")
            rows = cur.fetchall()
        conn.commit()
    return jsonify([{"email": r[0], **_account_out(json.loads(r[1]))} for r in rows])


@app.route("/api/auth/delete-account", methods=["POST"])
def delete_account():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    body = request.get_json(silent=True) or {}
    target_email = str(body.get("email", "")).strip().lower()
    if not target_email:
        return jsonify({"error": "missing email"}), 400
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM accounts WHERE email = %s", (target_email,))
            cur.execute("DELETE FROM trusted_devices WHERE email = %s", (target_email,))
            cur.execute("DELETE FROM passkeys WHERE email = %s", (target_email,))
        conn.commit()
    return jsonify({"ok": True})


def _third_party_service_row(row):
    return {"id": row[0], "name": row[1], "url": row[2], "username": row[3], "password": row[4], "category": row[5]}


_CLIENT_ERRORS_KEEP = 500


@app.route("/api/client-errors", methods=["POST"])
def report_client_error():
    # Anyone's app may report its own failed save (no rights needed - it's only a log line).
    # Everything is cut short so a broken or hostile client can't flood the table.
    body = request.get_json(silent=True) or {}
    def short(v, n):
        return str(v)[:n] if v is not None else None
    status = body.get("status")
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO client_errors (client_id, name, action, status, message, app_version, user_agent) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (short(request.headers.get("X-Client-Id") or body.get("clientId"), 128), short(body.get("name"), 80),
                 short(body.get("action"), 200), status if isinstance(status, int) else None,
                 short(body.get("message"), 300), short(body.get("version"), 20),
                 short(request.headers.get("User-Agent"), 200)),
            )
            cur.execute(
                "DELETE FROM client_errors WHERE id <= (SELECT max(id) FROM client_errors) - %s",
                (_CLIENT_ERRORS_KEEP,),
            )
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/admin/client-errors")
def list_client_errors():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT ts, name, action, status, message, app_version FROM client_errors ORDER BY id DESC LIMIT 200"
            )
            rows = cur.fetchall()
        conn.commit()
    return jsonify([
        {"ts": int(r[0].timestamp() * 1000), "name": r[1], "action": r[2], "status": r[3], "message": r[4], "version": r[5]}
        for r in rows
    ])


@app.route("/api/admin/third-party-services")
def list_third_party_services():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    with get_db() as conn:
        with conn.cursor() as cur:
            # Plain manual order (sort_order, set at insert time - see create_third_party_
            # service) - category is just an inline "(Category)" label next to each name
            # now, not a grouping key, so sorting BY it first (as this used to) no longer
            # matches what's actually on screen.
            cur.execute("SELECT id, name, url, username, password, category FROM third_party_services ORDER BY sort_order, name")
            rows = cur.fetchall()
        conn.commit()
    return jsonify([_third_party_service_row(r) for r in rows])


@app.route("/api/admin/third-party-services", methods=["POST"])
def create_third_party_service():
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    body = request.get_json(silent=True) or {}
    name = str(body.get("name", "")).strip()
    if not name:
        return jsonify({"error": "missing name"}), 400
    new_id = secrets.token_hex(4)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(sort_order), -1) + 1 FROM third_party_services")
            next_order = cur.fetchone()[0]
            cur.execute(
                "INSERT INTO third_party_services (id, name, url, username, password, category, sort_order) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (new_id, name, body.get("url"), body.get("username"), body.get("password"), body.get("category"), next_order),
            )
            cur.execute("SELECT id, name, url, username, password, category FROM third_party_services WHERE id = %s", (new_id,))
            row = cur.fetchone()
        conn.commit()
    return jsonify(_third_party_service_row(row))


@app.route("/api/admin/third-party-services/<service_id>", methods=["PUT"])
def update_third_party_service(service_id):
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    body = request.get_json(silent=True) or {}
    sets, params = [], []
    for key, col in (("name", "name"), ("url", "url"), ("username", "username"), ("password", "password"), ("category", "category")):
        if key in body:
            sets.append(f"{col} = %s")
            params.append(body[key])
    if not sets:
        return jsonify({"error": "nothing to update"}), 400
    params.append(service_id)
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(f"UPDATE third_party_services SET {', '.join(sets)} WHERE id = %s", params)
            updated = cur.rowcount
        conn.commit()
    if not updated:
        return jsonify({"error": "not found"}), 404
    return jsonify({"ok": True})


@app.route("/api/admin/third-party-services/<service_id>", methods=["DELETE"])
def delete_third_party_service(service_id):
    ok, err = _require_super_admin(request.args.get("clientId", ""))
    if not ok:
        return err
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM third_party_services WHERE id = %s", (service_id,))
        conn.commit()
    return jsonify({"ok": True})


@app.route("/api/vision", methods=["POST"])
def vision():
    body = request.get_json(force=True) or {}
    data_urls = body.get("dataUrls")
    if not data_urls:
        single = body.get("dataUrl", "")
        data_urls = [single] if single else []
    prompt_text = body.get("promptText", "")
    if not data_urls:
        return jsonify({"error": "unsupported image data"}), 400

    content = []
    for data_url in data_urls:
        match = DATA_URL_RE.match(data_url)
        if not match:
            return jsonify({"error": "unsupported image data"}), 400
        media_type, b64data = match.group(1), match.group(2)
        content.append({
            "type": "image",
            "source": {
                "type": "base64",
                "media_type": media_type,
                "data": b64data,
            },
        })
    content.append({"type": "text", "text": prompt_text})

    client = anthropic.Anthropic()
    try:
        response = client.messages.create(
            model="claude-sonnet-5-5",
            # Was 1000: a chip photo with many piles (one JSON entry each, plus the
            # per-reference color list and the "mixed" flag) could run past it, the reply
            # got cut off mid-JSON, and the whole count silently came back empty.
            max_tokens=4000,
            output_config={"effort": "low"},
            messages=[{"role": "user", "content": content}],
        )
    except anthropic.RateLimitError:
        return jsonify({"error": "rate limited, try again shortly"}), 429
    except anthropic.APIStatusError as e:
        return jsonify({"error": f"Claude API error: {e.status_code}"}), 502
    except anthropic.APIConnectionError:
        return jsonify({"error": "could not reach Claude API"}), 502

    text = "\n".join(block.text for block in response.content if block.type == "text")
    cleaned = text.replace("```json", "").replace("```", "").strip()
    try:
        parsed = json.loads(cleaned)
    except json.JSONDecodeError:
        # Tolerate a sentence before/after the JSON object.
        start, end = cleaned.find("{"), cleaned.rfind("}")
        try:
            parsed = json.loads(cleaned[start:end + 1]) if start != -1 and end > start else None
        except json.JSONDecodeError:
            parsed = None
        if parsed is None:
            app.logger.warning("vision: unparseable reply (stop_reason=%s): %s", getattr(response, "stop_reason", None), cleaned[:300])
            return jsonify({"error": "could not parse model response"}), 502
    return jsonify(parsed)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    # Opens _MIN_POOL_CONNS real connections to Supabase right now, before the app is
    # reachable at all, instead of lazily on whichever request happens to arrive first.
    # The initial page load fires several requests at once (state, identity, version,
    # session, auth settings - see index.html's init()), and each of those used to pay
    # its own multi-second connection-setup cost in parallel the first time anyone loaded
    # the app after a cold start - directly observed as a minute-plus "loading" screen
    # while testing the staging environment. This moves that cost to server startup,
    # where nobody's watching it happen.
    # Production runs under gunicorn - a real server, not Flask's development one (which
    # warns not to be used this way) - started from here so Render's start command
    # ("python server.py") stays the same. One process on purpose: the SSE subscribers
    # (_broadcast_state_changed), the caller/state caches and the DB pool all live in this
    # process's memory, and a second one would neither hear the other's saves nor fit the
    # free plan's 512MB as comfortably. Many threads instead, since every open phone
    # holds one for its /api/events stream. gunicorn doesn't run on Windows (local
    # development there) - it falls back to Flask's own server, as does DEBUG=1.
    use_gunicorn = os.environ.get("DEBUG") != "1"
    if use_gunicorn:
        try:
            from gunicorn.app.base import BaseApplication
        except Exception:  # not installed, or Windows (no fcntl)
            use_gunicorn = False
    if use_gunicorn:
        class _Server(BaseApplication):
            def load_config(self):
                for key, value in {
                    "bind": f"0.0.0.0:{port}",
                    "workers": 1,
                    "worker_class": "gthread",
                    # Every open phone holds one thread for its /api/events stream
                    # and needs more for its requests - 200 were all taken by the streams
                    # alone at a 200-player tournament, and every request then waited for a
                    # stream to end (up to _SSE_MAX_SECONDS). An idle thread costs little.
                    "threads": int(os.environ.get("WEB_THREADS", "800")),
                    # The worker's own heartbeat, not a per-request limit - SSE streams
                    # stay open far longer than this, which gthread allows.
                    "timeout": 120,
                    "graceful_timeout": 10,
                    "keepalive": 5,
                    "accesslog": "-",
                    # The pool is opened in the worker, not here before the fork - a
                    # connection inherited across a fork is shared by two processes, and a
                    # restarted worker would inherit the previous one's mid-use sockets.
                    # Best effort: if Supabase can't be reached at this moment (a network
                    # blip, a deploy overlapping the old instance), a crash here made
                    # gunicorn halt the whole server ("Worker failed to boot", exit status
                    # 3). The pool is opened on the first request instead.
                    "post_worker_init": lambda worker: _warm_pool(),
                }.items():
                    self.cfg.set(key, value)

            def load(self):
                return app

        _Server().run()
    else:
        _get_pool()
        # threaded=True is required - an SSE connection (/api/events) stays open
        # indefinitely, and a single-threaded server would block every other request
        # behind it for as long as any one tab stays connected.
        app.run(host="0.0.0.0", port=port, debug=os.environ.get("DEBUG") == "1", threaded=True)
