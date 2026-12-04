"""
Discord Score Bot v2
- ผู้เล่นลงชื่อ /register และส่งคะแนน /submit พร้อมหลักฐาน
- คะแนนนับเมื่อแอดมินอนุมัติเท่านั้น
- ไม่ต้องรีเซ็ต: เก็บประวัติทั้งหมด แล้วดูอันดับ "สัปดาห์นี้ / สัปดาห์ที่แล้ว / สะสมทั้งหมด" ได้
- แต่ละกิจกรรมอยู่ในหมวด (category) ดูอันดับแยกหมวดได้
- สัปดาห์เริ่มวันจันทร์ 00:00 เวลาไทย
- ทุกวัน 23:30 บอทอัปเดตตารางคะแนน (สัปดาห์นี้ + ALL TIME HIGH ของทุกคนที่มีคะแนน)
- ทุกวันจันทร์ 00:00 คะแนนสัปดาห์เริ่มนับใหม่ และสรุปสัปดาห์ที่แล้วลงห้องอันดับ
  (คะแนนทั้งหมดยังอยู่ในตาราง ALL TIME HIGH)
- สมาชิกที่ได้รับยศใดๆ จะถูก register เข้าระบบอัตโนมัติ (ต้องเปิด Server Members Intent)
"""
import asyncio
import csv
import io
import json
import shutil
import signal
import sqlite3
import tempfile
import time
import urllib.request
from datetime import datetime, timedelta, timezone, time as dtime
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands, tasks
from Mysever import server_on

import os
from dotenv import load_dotenv
load_dotenv()

TOKEN = os.environ["DISCORD_TOKEN"]
REVIEW_CHANNEL_ID = int(os.environ["REVIEW_CHANNEL_ID"])
GUILD_ID = os.environ.get("GUILD_ID")
MAX_SUBMISSIONS_PER_DAY = int(os.environ.get("MAX_SUBMISSIONS_PER_DAY", "0"))  # 0 = ไม่จำกัด
SUBMIT_COOLDOWN_SECONDS = int(os.environ.get("SUBMIT_COOLDOWN_SECONDS", "30"))

# --- ที่เก็บฐานข้อมูล + ระบบสำรองข้อมูลไว้ใน Discord -------------------------------
# DB_PATH            : ตำแหน่งไฟล์ฐานข้อมูล (ไม่ตั้ง = scores.db ข้างๆ bot.py)
#                      ถ้าใช้ Render Persistent Disk ให้ตั้งเป็น เช่น /var/data/scores.db
# BACKUP_CHANNEL_ID  : ห้อง Discord (ส่วนตัว) ที่ใช้เก็บไฟล์สำรอง ถ้าตั้งไว้ บอทจะ
#                      - ตอนเริ่ม: ดึงไฟล์สำรองล่าสุดมาเขียนทับ DB_PATH
#                      - ตอนทำงาน: อัปโหลดไฟล์สำรองใหม่ทุก BACKUP_INTERVAL_MINUTES นาที (เมื่อมีข้อมูลเปลี่ยน)
#                      - ตอนปิดบอท: สำรองครั้งสุดท้ายก่อนปิด
DB_PATH = os.path.abspath(os.environ.get("DB_PATH") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "scores.db"))
BACKUP_CHANNEL_ID = int(os.environ["BACKUP_CHANNEL_ID"]) if os.environ.get("BACKUP_CHANNEL_ID") else None
BACKUP_INTERVAL_MINUTES = max(1, int(os.environ.get("BACKUP_INTERVAL_MINUTES", "5")))
BACKUP_KEEP = max(1, int(os.environ.get("BACKUP_KEEP", "5")))  # เก็บไฟล์สำรองย้อนหลังกี่ไฟล์
BACKUP_FILENAME = "scores_backup.db"
DISCORD_API = "https://discord.com/api/v10"
HTTP_UA = "DiscordBot (score-bot-backup, 1.0)"

TZ = timezone(timedelta(hours=7))  # เวลาไทย
ALL_TIME_TITLE = "ALL TIME HIGH"  # ชื่อหัวข้อตารางคะแนนสะสมทั้งหมด (แก้ตรงนี้ที่เดียว)
DEFAULT_CATEGORY = "ทั่วไป"
ADJUST_CATEGORY = "ปรับโดยแอดมิน"

# ---------------------------------------------------------------- Database


def _http_json(url: str):
    req = urllib.request.Request(url, headers={"Authorization": f"Bot {TOKEN}", "User-Agent": HTTP_UA})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.load(r)


def restore_from_discord() -> bool:
    """ดึงไฟล์สำรองล่าสุดจากห้องสำรองมาเขียนทับ DB_PATH
    คืน True = กู้คืนแล้ว, False = ยังไม่มีไฟล์สำรองในห้อง (ใช้ไฟล์ในเครื่องต่อ)
    โยน error ถ้าติดต่อ Discord ไม่ได้ (กันไม่ให้เริ่มด้วยฐานข้อมูลว่างแล้วไปทับไฟล์สำรองดีๆ)"""
    me = _http_json(f"{DISCORD_API}/users/@me")
    msgs = _http_json(f"{DISCORD_API}/channels/{BACKUP_CHANNEL_ID}/messages?limit=50")  # ใหม่ -> เก่า
    att = next(
        (
            a
            for m in msgs
            if m["author"]["id"] == me["id"]
            for a in m.get("attachments", [])
            if a["filename"] == BACKUP_FILENAME
        ),
        None,
    )
    if att is None:
        return False

    fd, tmp = tempfile.mkstemp(suffix=".db", dir=os.path.dirname(DB_PATH))
    os.close(fd)
    try:
        req = urllib.request.Request(att["url"], headers={"User-Agent": HTTP_UA})
        with urllib.request.urlopen(req, timeout=60) as r, open(tmp, "wb") as f:
            shutil.copyfileobj(r, f)
        chk = sqlite3.connect(tmp)
        try:
            if chk.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise RuntimeError("ไฟล์สำรองเสียหาย")
        finally:
            chk.close()
        if os.path.exists(DB_PATH):
            shutil.copy2(DB_PATH, DB_PATH + ".pre-restore")  # เก็บไฟล์เดิมไว้เผื่อต้องย้อนกลับ
        for ext in ("-journal", "-wal", "-shm"):
            if os.path.exists(DB_PATH + ext):
                os.remove(DB_PATH + ext)
        os.replace(tmp, DB_PATH)
        return True
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def restore_with_retry() -> bool:
    for attempt in range(1, 4):
        try:
            return restore_from_discord()
        except Exception as e:
            print(f"[restore] ครั้งที่ {attempt} ล้มเหลว: {e!r}")
            if attempt == 3:
                raise RuntimeError(
                    "ดึงไฟล์สำรองจาก Discord ไม่สำเร็จ ตรวจ BACKUP_CHANNEL_ID และสิทธิ์ของบอท "
                    "(ดู/อ่านประวัติ/ส่งไฟล์) — หยุดเริ่มบอทเพื่อไม่ให้ข้อมูลหาย"
                ) from e
            time.sleep(3 * attempt)


os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
DB_RESTORED = False
if BACKUP_CHANNEL_ID:
    DB_RESTORED = restore_with_retry()
    print("[restore] กู้ข้อมูลจากไฟล์สำรองใน Discord แล้ว" if DB_RESTORED else "[restore] ยังไม่มีไฟล์สำรองในห้อง ใช้ไฟล์ในเครื่อง")
print(f"[db] ใช้ฐานข้อมูลที่ {DB_PATH}")

db = sqlite3.connect(DB_PATH)
db.row_factory = sqlite3.Row
db.executescript(
    """
    CREATE TABLE IF NOT EXISTS players (
        user_id       INTEGER PRIMARY KEY,
        registered_at TEXT DEFAULT (datetime('now'))
    );
    CREATE TABLE IF NOT EXISTS activities (
        name           TEXT PRIMARY KEY,
        points         REAL NOT NULL,
        max_per_submit INTEGER NOT NULL DEFAULT 100
    );
    CREATE TABLE IF NOT EXISTS submissions (
        id                INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id           INTEGER NOT NULL,
        activity          TEXT NOT NULL,
        amount            INTEGER NOT NULL,
        points            REAL NOT NULL,
        status            TEXT NOT NULL DEFAULT 'pending',
        review_message_id INTEGER,
        reviewed_by       INTEGER,
        created_at        TEXT DEFAULT (datetime('now'))
    );
    CREATE TABLE IF NOT EXISTS adjustments (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id    INTEGER NOT NULL,
        points     REAL NOT NULL,
        reason     TEXT,
        by_admin   INTEGER,
        created_at TEXT DEFAULT (datetime('now'))
    );
    """
)


def ensure_column(table: str, column: str, ddl: str):
    cols = [r["name"] for r in db.execute(f"PRAGMA table_info({table})")]
    if column not in cols:
        db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")


# อัปเกรดฐานข้อมูลเดิมอัตโนมัติ (ข้อมูลเก่าไม่หาย)
ensure_column("activities", "category", f"TEXT NOT NULL DEFAULT '{DEFAULT_CATEGORY}'")
ensure_column("submissions", "category", f"TEXT NOT NULL DEFAULT '{DEFAULT_CATEGORY}'")
ensure_column("adjustments", "category", f"TEXT NOT NULL DEFAULT '{ADJUST_CATEGORY}'")
db.commit()


db.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")
db.commit()


def get_setting(key: str) -> Optional[str]:
    row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row else None


def set_setting(key: str, value) -> None:
    db.execute(
        "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )
    db.commit()


def del_setting(key: str) -> None:
    db.execute("DELETE FROM settings WHERE key=?", (key,))
    db.commit()


# ---------------------------------------------------------------- ช่วงเวลา
def week_bounds(period: str):
    """คืน (เริ่ม, สิ้นสุด) เวลาไทย ของสัปดาห์ หรือ None ถ้าเป็น 'all'"""
    if period not in ("week", "lastweek"):
        return None
    now = datetime.now(TZ)
    monday = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "lastweek":
        monday -= timedelta(days=7)
    return monday, monday + timedelta(days=7)


def period_range(period: str):
    wb = week_bounds(period)
    if not wb:
        return None, None
    to_utc = lambda d: d.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return to_utc(wb[0]), to_utc(wb[1])


def period_label(period: str) -> str:
    wb = week_bounds(period)
    if not wb:
        return ALL_TIME_TITLE
    name = "สัปดาห์นี้" if period == "week" else "สัปดาห์ที่แล้ว"
    return f"{name} ({wb[0]:%d/%m} – {(wb[1] - timedelta(days=1)):%d/%m})"


PERIOD_CHOICES = [
    app_commands.Choice(name="สัปดาห์นี้", value="week"),
    app_commands.Choice(name="สัปดาห์ที่แล้ว", value="lastweek"),
    app_commands.Choice(name=f"{ALL_TIME_TITLE} (สะสมทั้งหมด)", value="all"),
]


# ---------------------------------------------------------------- คำนวณคะแนน
def _rows_sql(period: str, category: Optional[str] = None, user_id: Optional[int] = None):
    """SQL รวมคะแนนที่อนุมัติแล้ว + การปรับด้วยมือ ตามช่วงเวลา/หมวด/ผู้เล่น"""
    start, end = period_range(period)

    def build(extra):
        conds, params = list(extra), []
        if start:
            conds += ["created_at>=?", "created_at<?"]
            params += [start, end]
        if category:
            conds.append("category=?")
            params.append(category)
        if user_id:
            conds.append("user_id=?")
            params.append(user_id)
        return (" AND ".join(conds) or "1=1"), params

    ws, ps = build(["status='approved'"])
    wa, pa = build([])
    sql = (
        f"SELECT user_id, category, points FROM submissions WHERE {ws} "
        f"UNION ALL SELECT user_id, category, points FROM adjustments WHERE {wa}"
    )
    return sql, ps + pa


def user_total(user_id: int, period: str = "all", category: Optional[str] = None) -> float:
    sql, params = _rows_sql(period, category, user_id)
    return db.execute(f"SELECT COALESCE(SUM(points),0) FROM ({sql})", params).fetchone()[0]


def ranking(period: str, category: Optional[str] = None, limit: Optional[int] = None):
    sql, params = _rows_sql(period, category)
    q = f"SELECT user_id, SUM(points) AS total FROM ({sql}) GROUP BY user_id HAVING total != 0 ORDER BY total DESC"
    if limit:
        q += f" LIMIT {int(limit)}"
    return db.execute(q, params).fetchall()


def breakdown(user_id: int, period: str):
    sql, params = _rows_sql(period, None, user_id)
    return db.execute(
        f"SELECT category, SUM(points) AS total FROM ({sql}) GROUP BY category ORDER BY total DESC", params
    ).fetchall()


def fmt(n: float) -> str:
    return f"{n:g}"


def thai_time(utc_str: str) -> str:
    dt = datetime.strptime(utc_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    return dt.astimezone(TZ).strftime("%d/%m %H:%M")


# ---------------------------------------------------------------- Review buttons
class ReviewView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    async def _handle(self, interaction: discord.Interaction, approve: bool):
        if not interaction.user.guild_permissions.manage_guild:
            await interaction.response.send_message("เฉพาะแอดมินเท่านั้น", ephemeral=True)
            return

        row = db.execute(
            "SELECT * FROM submissions WHERE review_message_id=?", (interaction.message.id,)
        ).fetchone()
        if row is None or row["status"] != "pending":
            await interaction.response.send_message("รายการนี้ถูกตรวจไปแล้ว", ephemeral=True)
            return

        status = "approved" if approve else "rejected"
        db.execute(
            "UPDATE submissions SET status=?, reviewed_by=? WHERE id=?",
            (status, interaction.user.id, row["id"]),
        )
        db.commit()

        embed = interaction.message.embeds[0]
        embed.colour = discord.Colour.green() if approve else discord.Colour.red()
        embed.set_footer(
            text=f"{'✅ อนุมัติ' if approve else '❌ ปฏิเสธ'} โดย {interaction.user.display_name}"
        )
        await interaction.response.edit_message(embed=embed, view=None)

        try:
            user = await interaction.client.fetch_user(row["user_id"])
            if approve:
                msg = (
                    f"✅ รายการ #{row['id']} ({row['activity']} x{row['amount']}) "
                    f"ได้รับอนุมัติ +{fmt(row['points'])} คะแนน\n"
                    f"สัปดาห์นี้ {fmt(user_total(row['user_id'], 'week'))} | "
                    f"สะสม {fmt(user_total(row['user_id']))}"
                )
            else:
                msg = f"❌ รายการ #{row['id']} ({row['activity']} x{row['amount']}) ไม่ได้รับอนุมัติ"
            await user.send(msg)
        except discord.HTTPException:
            pass

    @discord.ui.button(label="อนุมัติ", style=discord.ButtonStyle.success, custom_id="review:approve")
    async def approve(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle(interaction, True)

    @discord.ui.button(label="ปฏิเสธ", style=discord.ButtonStyle.danger, custom_id="review:reject")
    async def reject(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle(interaction, False)


# ---------------------------------------------------------------- Bot
class ScoreBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.members = True  # ต้องเปิด "Server Members Intent" ใน Developer Portal ด้วย (ใช้จับตอนสมาชิกได้ยศ)
        super().__init__(command_prefix="!", intents=intents)

    async def setup_hook(self):
        self.add_view(ReviewView())
        if not daily_leaderboard.is_running():
            daily_leaderboard.start()
        if not weekly_reset.is_running():
            weekly_reset.start()
        if BACKUP_CHANNEL_ID and not backup_loop.is_running():
            backup_loop.start()
        try:  # Render ส่ง SIGTERM ตอนรีสตาร์ท/ดีพลอย -> ปิดอย่างเรียบร้อยเพื่อสำรองข้อมูลก่อน
            asyncio.get_running_loop().add_signal_handler(
                signal.SIGTERM, lambda: asyncio.ensure_future(self.close())
            )
        except (NotImplementedError, RuntimeError, ValueError):
            pass  # เช่น Windows
        if GUILD_ID:
            guild = discord.Object(id=int(GUILD_ID))
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
        else:
            await self.tree.sync()


    async def close(self):
        global _final_backup_done
        if BACKUP_CHANNEL_ID and not _final_backup_done:
            _final_backup_done = True
            try:
                print(f"[backup] ก่อนปิด: {await asyncio.wait_for(backup_db(), timeout=20)}")
            except Exception as e:
                print(f"[backup] ก่อนปิดล้มเหลว: {e!r}")
        await super().close()


_final_backup_done = False
bot = ScoreBot()


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} ({bot.user.id})")


@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    """สมาชิกได้รับยศใดก็ตาม -> register เข้าระบบทันที"""
    if after.bot:
        return
    gained = set(after.roles) - set(before.roles)
    if not gained:
        return
    cur = db.execute("INSERT OR IGNORE INTO players (user_id) VALUES (?)", (after.id,))
    db.commit()
    if cur.rowcount:
        names = ", ".join(r.name for r in gained)
        print(f"[auto-register] {after} ({after.id}) ได้ยศ {names} -> ลงชื่อให้อัตโนมัติ")
        try:
            await after.send(f"✅ คุณได้รับยศ **{names}** ระบบลงชื่อเข้าร่วมกิจกรรมให้อัตโนมัติแล้ว ส่งคะแนนได้ด้วย /submit")
        except discord.HTTPException:
            pass  # ปิด DM ไว้ ไม่เป็นไร


# ---------------------------------------------------------------- อัปเดตอันดับอัตโนมัติ
MEDALS = ["🥇", "🥈", "🥉"]


def _board_lines(rows) -> str:
    lines = []
    for i, r in enumerate(rows):
        mark = MEDALS[i] if i < 3 else "`" + str(i + 1) + ".`"
        lines.append(f"{mark} <@{r['user_id']}> — **{fmt(r['total'])}**")
    return "\n".join(lines) or "ยังไม่มีคะแนน"


def _rank_embeds(title: str, rows, colour) -> list:
    """สร้างตารางอันดับของ 'ทุกคน' โดยแบ่งเป็นหลาย embed อัตโนมัติถ้ายาวเกินลิมิตของ Discord"""
    if not rows:
        return [discord.Embed(title=title, description="ยังไม่มีคะแนน", colour=colour)]
    pages, buf, size = [], [], 0
    for i, r in enumerate(rows):
        mark = MEDALS[i] if i < 3 else "`" + str(i + 1) + ".`"
        line = f"{mark} <@{r['user_id']}> — **{fmt(r['total'])}**"
        if buf and size + len(line) + 1 > 3800:
            pages.append(buf)
            buf, size = [], 0
        buf.append(line)
        size += len(line) + 1
    pages.append(buf)
    return [
        discord.Embed(
            title=title if n == 0 else f"{title} (ต่อ {n + 1})",
            description="\n".join(page_lines),
            colour=colour,
        )
        for n, page_lines in enumerate(pages)
    ]


def group_embeds(embeds: list, max_chars: int = 5500, max_count: int = 10) -> list:
    """จัด embed เป็นกลุ่มต่อ 1 ข้อความ (Discord จำกัด 10 embed และรวมไม่เกิน 6000 ตัวอักษรต่อข้อความ)"""
    groups, cur, size = [], [], 0
    for e in embeds:
        n = len(e)
        if cur and (size + n > max_chars or len(cur) >= max_count):
            groups.append(cur)
            cur, size = [], 0
        cur.append(e)
        size += n
    if cur:
        groups.append(cur)
    return groups


def build_board_embeds() -> list:
    now = datetime.now(TZ)
    embeds = _rank_embeds(f"📅 {period_label('week')}", ranking("week"), discord.Colour.gold())
    embeds += _rank_embeds(f"🏆 {ALL_TIME_TITLE}", ranking("all"), discord.Colour.purple())

    cats = [r["category"] for r in db.execute("SELECT DISTINCT category FROM activities ORDER BY category LIMIT 8")]
    cat_embed = discord.Embed(title="📂 แยกหมวด (สัปดาห์นี้ Top 3)", colour=discord.Colour.blurple())
    for c in cats:
        rows = ranking("week", c, limit=3)
        if rows:
            cat_embed.add_field(name=f"📂 {c}", value=_board_lines(rows), inline=True)
    if cat_embed.fields:
        embeds.append(cat_embed)

    embeds[-1].set_footer(
        text=f"อัปเดตล่าสุด {now:%d/%m/%Y %H:%M} น. · อัปเดตอัตโนมัติทุกวัน 23:30 น. · "
        f"คะแนนสัปดาห์รีเซ็ตทุกวันจันทร์ 00:00 น."
    )
    return embeds


# เก็บ id ข้อความอันดับเป็นรายการ (ตารางยาวจะถูกแบ่งเป็นหลายข้อความ) เข้ากันได้กับค่าเดิม leaderboard_message_id
def _load_board_ids() -> list:
    raw = get_setting("leaderboard_message_ids")
    if raw:
        try:
            return [int(x) for x in json.loads(raw)]
        except (ValueError, TypeError):
            return []
    old = get_setting("leaderboard_message_id")
    return [int(old)] if old else []


def _save_board_ids(ids: list) -> None:
    set_setting("leaderboard_message_ids", json.dumps(ids))
    del_setting("leaderboard_message_id")


async def _get_board_channel():
    ch_id = get_setting("leaderboard_channel_id")
    if not ch_id:
        return None
    return bot.get_channel(int(ch_id)) or await bot.fetch_channel(int(ch_id))


async def update_leaderboard_message() -> str:
    """อัปเดต (แก้ไขข้อความเดิม) หรือโพสต์ข้อความอันดับ คืนข้อความสถานะ"""
    if not get_setting("leaderboard_channel_id"):
        return "ยังไม่ได้ตั้งห้องอันดับ"
    try:
        channel = await _get_board_channel()
    except discord.HTTPException:
        return "เข้าห้องนี้ไม่ได้ ตรวจสิทธิ์ของบอท"

    groups = group_embeds(build_board_embeds())
    old_ids = _load_board_ids()
    new_ids = []
    try:
        for i, embeds in enumerate(groups):
            msg = None
            if i < len(old_ids):
                try:
                    msg = await channel.fetch_message(old_ids[i])
                    await msg.edit(embeds=embeds)
                except discord.NotFound:
                    msg = None  # ข้อความถูกลบ -> โพสต์ใหม่
            if msg is None:
                msg = await channel.send(embeds=embeds)
            new_ids.append(msg.id)
    except discord.HTTPException as e:
        _save_board_ids(new_ids + old_ids[len(new_ids):])
        return f"อัปเดตไม่สำเร็จ (บอทอาจไม่มีสิทธิ์ในห้องนี้): {e}"

    for extra in old_ids[len(groups):]:  # ตารางสั้นลง -> ลบข้อความส่วนเกิน
        try:
            await (await channel.fetch_message(extra)).delete()
        except discord.HTTPException:
            pass
    _save_board_ids(new_ids)
    return "อัปเดตตารางคะแนนแล้ว"


@tasks.loop(time=dtime(hour=23, minute=30, tzinfo=TZ))
async def daily_leaderboard():
    try:
        print(f"[leaderboard] {await update_leaderboard_message()}")
    except Exception as e:  # กัน loop หยุดทำงานถ้ามีข้อผิดพลาด
        print(f"[leaderboard] error: {e!r}")


@daily_leaderboard.before_loop
async def _before_daily_leaderboard():
    await bot.wait_until_ready()


# ---------------------------------------------------------------- รีเซ็ตคะแนนสัปดาห์ทุกวันจันทร์ 00:00
# คะแนนสัปดาห์คำนวณจากช่วงเวลา (จันทร์ 00:00 – อาทิตย์) จึงเริ่มนับใหม่เองทุกวันจันทร์
# ส่วนคะแนนทั้งหมดอยู่ในตาราง ALL TIME HIGH เสมอ งานนี้ทำหน้าที่ "ประกาศสรุปสัปดาห์ที่แล้ว + รีเฟรชตาราง"
async def run_weekly_reset() -> None:
    this_monday = week_bounds("week")[0].strftime("%Y-%m-%d")
    last = get_setting("last_weekly_reset")
    if last == this_monday:
        return  # สัปดาห์นี้ทำไปแล้ว (กันซ้ำ)
    set_setting("last_weekly_reset", this_monday)
    if last is None:
        return  # เริ่มใช้ครั้งแรก แค่จดวันที่ ยังไม่ต้องประกาศ

    if not get_setting("leaderboard_channel_id"):
        return
    try:
        channel = await _get_board_channel()
        rows = ranking("lastweek")
        if rows:
            embeds = _rank_embeds(f"🗓️ สรุปคะแนน {period_label('lastweek')}", rows, discord.Colour.green())
            embeds[-1].set_footer(text=f"คะแนนสัปดาห์เริ่มนับใหม่แล้ว · คะแนนทั้งหมดอยู่ในตาราง {ALL_TIME_TITLE}")
            for g in group_embeds(embeds):
                await channel.send(embeds=g)
        print(f"[weekly] {await update_leaderboard_message()}")
    except Exception as e:
        print(f"[weekly] error: {e!r}")


@tasks.loop(time=dtime(hour=0, minute=0, tzinfo=TZ))
async def weekly_reset():
    try:
        await run_weekly_reset()
    except Exception as e:
        print(f"[weekly] error: {e!r}")


@weekly_reset.before_loop
async def _before_weekly_reset():
    await bot.wait_until_ready()
    try:  # ถ้าบอทหลับ/ปิดอยู่ตอนจันทร์ 00:00 ให้ทำย้อนหลังตอนเปิดบอท
        await run_weekly_reset()
    except Exception as e:
        print(f"[weekly] catch-up error: {e!r}")


# ---------------------------------------------------------------- สำรองฐานข้อมูลขึ้น Discord
_last_backup_changes = 0 if DB_RESTORED else -1  # -1 = ยังไม่เคยสำรองเลย -> สำรองทันทีรอบแรก


async def backup_db(force: bool = False) -> str:
    """อัปโหลดสำเนาฐานข้อมูลขึ้นห้องสำรอง (ข้ามถ้าไม่มีอะไรเปลี่ยน) และลบไฟล์สำรองเก่าเกิน BACKUP_KEEP"""
    global _last_backup_changes
    if not BACKUP_CHANNEL_ID:
        return "ไม่ได้ตั้ง BACKUP_CHANNEL_ID"
    changes = db.total_changes
    if not force and changes == _last_backup_changes:
        return "ไม่มีข้อมูลเปลี่ยน ข้ามการสำรอง"

    fd, tmp = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    try:
        dst = sqlite3.connect(tmp)
        try:
            db.backup(dst)  # สำเนาที่สอดคล้องกัน แม้กำลังเขียนข้อมูลอยู่
        finally:
            dst.close()
        if os.path.getsize(tmp) > 9 * 1024 * 1024:
            return "ไฟล์ใหญ่เกินลิมิตอัปโหลดของ Discord"
        channel = bot.get_channel(BACKUP_CHANNEL_ID) or await bot.fetch_channel(BACKUP_CHANNEL_ID)
        await channel.send(
            content=f"💾 สำรองข้อมูล {datetime.now(TZ):%d/%m/%Y %H:%M} น.",
            file=discord.File(tmp, filename=BACKUP_FILENAME),
        )
        _last_backup_changes = changes
    finally:
        os.remove(tmp)

    # ลบไฟล์สำรองเก่า เหลือแค่ BACKUP_KEEP ไฟล์ล่าสุด
    mine = [
        m
        async for m in channel.history(limit=100)
        if m.author.id == bot.user.id and any(a.filename == BACKUP_FILENAME for a in m.attachments)
    ]
    for old in mine[BACKUP_KEEP:]:
        try:
            await old.delete()
        except discord.HTTPException:
            pass
    return "สำรองข้อมูลแล้ว"


@tasks.loop(minutes=BACKUP_INTERVAL_MINUTES)
async def backup_loop():
    try:
        print(f"[backup] {await backup_db()}")
    except Exception as e:  # กัน loop หยุดทำงาน
        print(f"[backup] error: {e!r}")


@backup_loop.before_loop
async def _before_backup_loop():
    await bot.wait_until_ready()


async def activity_autocomplete(interaction: discord.Interaction, current: str):
    rows = db.execute(
        "SELECT name, points, category FROM activities WHERE name LIKE ? LIMIT 25", (f"%{current}%",)
    ).fetchall()
    return [
        app_commands.Choice(
            name=f"[{r['category']}] {r['name']} ({fmt(r['points'])} แต้ม/หน่วย)"[:100], value=r["name"]
        )
        for r in rows
    ]


async def category_autocomplete(interaction: discord.Interaction, current: str):
    rows = db.execute(
        "SELECT DISTINCT category FROM activities WHERE category LIKE ? LIMIT 25", (f"%{current}%",)
    ).fetchall()
    return [app_commands.Choice(name=r["category"], value=r["category"]) for r in rows]


# ---------------------------------------------------------------- Player commands
@bot.tree.command(name="register", description="ลงชื่อเข้าร่วมกิจกรรม")
async def register(interaction: discord.Interaction):
    cur = db.execute("INSERT OR IGNORE INTO players (user_id) VALUES (?)", (interaction.user.id,))
    db.commit()
    if cur.rowcount:
        await interaction.response.send_message("ลงชื่อเรียบร้อย ส่งคะแนนได้ด้วย /submit", ephemeral=True)
    else:
        await interaction.response.send_message("คุณลงชื่อไว้แล้ว", ephemeral=True)


@bot.tree.command(name="submit", description="ส่งคะแนนกิจกรรมพร้อมหลักฐาน (รอแอดมินอนุมัติ)")
@app_commands.describe(activity="ชื่อกิจกรรม", amount="จำนวนครั้ง/หน่วยที่ทำได้", proof="รูปหรือคลิปหลักฐาน")
@app_commands.autocomplete(activity=activity_autocomplete)
@app_commands.checks.cooldown(1, SUBMIT_COOLDOWN_SECONDS, key=lambda i: i.user.id)
async def submit(
    interaction: discord.Interaction,
    activity: str,
    amount: app_commands.Range[int, 1, 10000],
    proof: discord.Attachment,
):
    uid = interaction.user.id

    if not db.execute("SELECT 1 FROM players WHERE user_id=?", (uid,)).fetchone():
        await interaction.response.send_message("กรุณาลงชื่อก่อนด้วย /register", ephemeral=True)
        return

    act = db.execute("SELECT * FROM activities WHERE name=?", (activity,)).fetchone()
    if act is None:
        await interaction.response.send_message("ไม่พบกิจกรรมนี้ ลองใช้ /activities ดูรายการ", ephemeral=True)
        return

    if amount > act["max_per_submit"]:
        await interaction.response.send_message(
            f"กิจกรรมนี้ส่งได้สูงสุด {act['max_per_submit']} ต่อครั้ง", ephemeral=True
        )
        return

    if not (proof.content_type or "").startswith(("image/", "video/")):
        await interaction.response.send_message("หลักฐานต้องเป็นรูปหรือคลิปเท่านั้น", ephemeral=True)
        return

    # จำกัดจำนวนต่อวัน (ตามเวลาไทย) เฉพาะเมื่อตั้งค่ามากกว่า 0 ถ้าเป็น 0 = ไม่จำกัด
    if MAX_SUBMISSIONS_PER_DAY > 0:
        today_count = db.execute(
            "SELECT COUNT(*) FROM submissions WHERE user_id=? "
            "AND date(created_at,'+7 hours')=date('now','+7 hours') AND status!='rejected'",
            (uid,),
        ).fetchone()[0]
        if today_count >= MAX_SUBMISSIONS_PER_DAY:
            await interaction.response.send_message(
                f"วันนี้ส่งครบ {MAX_SUBMISSIONS_PER_DAY} รายการแล้ว พรุ่งนี้ค่อยส่งใหม่", ephemeral=True
            )
            return

    await interaction.response.defer(ephemeral=True)

    channel = bot.get_channel(REVIEW_CHANNEL_ID) or await bot.fetch_channel(REVIEW_CHANNEL_ID)
    points = amount * act["points"]
    category = act["category"]

    cur = db.execute(
        "INSERT INTO submissions (user_id, activity, amount, points, category) VALUES (?,?,?,?,?)",
        (uid, activity, amount, points, category),
    )
    sub_id = cur.lastrowid
    db.commit()

    embed = discord.Embed(title=f"รายการส่งคะแนน #{sub_id}", colour=discord.Colour.orange())
    embed.add_field(name="ผู้เล่น", value=f"{interaction.user.mention} (`{uid}`)", inline=False)
    embed.add_field(name="หมวด", value=category)
    embed.add_field(name="กิจกรรม", value=activity)
    embed.add_field(name="จำนวน", value=str(amount))
    embed.add_field(name="คะแนนที่จะได้", value=fmt(points))
    embed.set_footer(text="⏳ รอตรวจสอบ")

    file = await proof.to_file()
    msg = await channel.send(embed=embed, file=file, view=ReviewView())
    db.execute("UPDATE submissions SET review_message_id=? WHERE id=?", (msg.id, sub_id))
    db.commit()

    await interaction.followup.send(
        f"ส่งรายการ #{sub_id} แล้ว [{category}] {activity} x{amount} = {fmt(points)} แต้ม รอแอดมินตรวจสอบ",
        ephemeral=True,
    )


@bot.tree.command(name="mypoints", description="ดูคะแนนของฉัน (สัปดาห์นี้ / สะสม / แยกหมวด)")
async def mypoints(interaction: discord.Interaction):
    uid = interaction.user.id
    rows = db.execute(
        "SELECT id, category, activity, amount, points, status FROM submissions "
        "WHERE user_id=? ORDER BY id DESC LIMIT 10",
        (uid,),
    ).fetchall()
    pending = db.execute(
        "SELECT COALESCE(SUM(points),0) FROM submissions WHERE user_id=? AND status='pending'", (uid,)
    ).fetchone()[0]

    icon = {"approved": "✅", "pending": "⏳", "rejected": "❌", "cancelled": "🚫"}
    history = [
        f"{icon[r['status']]} #{r['id']} [{r['category']}] {r['activity']} x{r['amount']} → {fmt(r['points'])}"
        for r in rows
    ] or ["ยังไม่มีประวัติ"]

    this_week = breakdown(uid, "week")
    week_lines = [f"• {r['category']}: {fmt(r['total'])}" for r in this_week] or ["ยังไม่มีคะแนนสัปดาห์นี้"]

    embed = discord.Embed(title="คะแนนของฉัน", colour=discord.Colour.blurple())
    embed.add_field(name="สัปดาห์นี้", value=fmt(user_total(uid, "week")))
    embed.add_field(name="สัปดาห์ที่แล้ว", value=fmt(user_total(uid, "lastweek")))
    embed.add_field(name="สะสมทั้งหมด", value=fmt(user_total(uid, "all")))
    embed.add_field(name="สัปดาห์นี้แยกหมวด", value="\n".join(week_lines), inline=False)
    embed.add_field(name="รอตรวจ", value=fmt(pending))
    embed.add_field(name="10 รายการล่าสุด", value="\n".join(history), inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="leaderboard", description="ดูอันดับคะแนน (เลือกช่วงเวลา/หมวดได้)")
@app_commands.describe(period="ช่วงเวลา (ไม่เลือก = สัปดาห์นี้)", category="เลือกหมวด (ไม่เลือก = รวมทุกหมวด)")
@app_commands.choices(period=PERIOD_CHOICES)
@app_commands.autocomplete(category=category_autocomplete)
async def leaderboard(
    interaction: discord.Interaction,
    period: Optional[app_commands.Choice[str]] = None,
    category: Optional[str] = None,
):
    p = period.value if period else "week"
    rows = ranking(p, category, limit=10)
    title = f"🏆 อันดับ — {period_label(p)}"
    if category:
        title += f" · หมวด {category}"
    if not rows:
        await interaction.response.send_message(f"{title}\nยังไม่มีคะแนนในช่วงนี้")
        return
    medals = ["🥇", "🥈", "🥉"]
    lines = [
        f"{medals[i] if i < 3 else f'`{i + 1}.`'} <@{r['user_id']}> — **{fmt(r['total'])}**"
        for i, r in enumerate(rows)
    ]
    embed = discord.Embed(title=title, description="\n".join(lines), colour=discord.Colour.gold())
    await interaction.response.send_message(embed=embed)


@bot.tree.command(name="activities", description="ดูรายการกิจกรรมและอัตราคะแนน แยกตามหมวด")
async def activities(interaction: discord.Interaction):
    rows = db.execute("SELECT * FROM activities ORDER BY category, name").fetchall()
    if not rows:
        await interaction.response.send_message("ยังไม่มีกิจกรรม", ephemeral=True)
        return
    groups: dict[str, list[str]] = {}
    for r in rows:
        groups.setdefault(r["category"], []).append(
            f"• **{r['name']}** — {fmt(r['points'])} แต้ม/หน่วย (สูงสุด {r['max_per_submit']}/ครั้ง)"
        )
    embed = discord.Embed(title="รายการกิจกรรม", colour=discord.Colour.blurple())
    for cat, lines in groups.items():
        embed.add_field(name=f"📂 {cat}", value="\n".join(lines), inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


# ---------------------------------------------------------------- Admin commands
admin = app_commands.Group(
    name="admin",
    description="คำสั่งแอดมิน",
    default_permissions=discord.Permissions(manage_guild=True),
    guild_only=True,
)


APPLY_CHOICES = [
    app_commands.Choice(name="เฉพาะรายการใหม่ (ค่าเริ่มต้น)", value="new"),
    app_commands.Choice(name="รวมรายการที่ยังรอตรวจ", value="pending"),
    app_commands.Choice(name="ย้อนหลังเฉพาะสัปดาห์นี้", value="week"),
    app_commands.Choice(name="ย้อนหลังทั้งหมด", value="all"),
]


@admin.command(name="set_activity", description="เพิ่ม/แก้ไขกิจกรรม อัตราคะแนน และหมวด")
@app_commands.describe(
    name="ชื่อกิจกรรม (ชื่อเดิม = แก้ไขกิจกรรมนั้น)",
    points="คะแนนต่อ 1 หน่วย",
    category="หมวดหัวข้อ (ไม่ใส่ = ใช้ค่าเดิม)",
    max_per_submit="ส่งได้สูงสุดต่อครั้ง (ไม่ใส่ = ใช้ค่าเดิม)",
    apply_to="อัตราใหม่ให้มีผลกับรายการเก่าด้วยไหม (ไม่เลือก = เฉพาะรายการใหม่)",
)
@app_commands.choices(apply_to=APPLY_CHOICES)
@app_commands.autocomplete(category=category_autocomplete, name=activity_autocomplete)
@app_commands.checks.has_permissions(manage_guild=True)
async def set_activity(
    interaction: discord.Interaction,
    name: str,
    points: float,
    category: Optional[str] = None,
    max_per_submit: Optional[int] = None,
    apply_to: Optional[app_commands.Choice[str]] = None,
):
    await interaction.response.defer(ephemeral=True)

    old = db.execute("SELECT * FROM activities WHERE name=?", (name,)).fetchone()
    category = category or (old["category"] if old else DEFAULT_CATEGORY)
    max_per_submit = max_per_submit or (old["max_per_submit"] if old else 100)

    db.execute(
        "INSERT INTO activities (name, points, max_per_submit, category) VALUES (?,?,?,?) "
        "ON CONFLICT(name) DO UPDATE SET points=excluded.points, "
        "max_per_submit=excluded.max_per_submit, category=excluded.category",
        (name, points, max_per_submit, category),
    )
    db.commit()

    rate_txt = f"{fmt(old['points'])} → {fmt(points)}" if old and old["points"] != points else fmt(points)
    lines = [f"ตั้งกิจกรรม **{name}** หมวด **{category}** อัตรา {rate_txt} แต้ม/หน่วย (สูงสุด {max_per_submit}/ครั้ง)"]

    scope = apply_to.value if apply_to else "new"
    if scope == "new":
        if old and old["points"] != points:
            lines.append("อัตราใหม่มีผลกับรายการที่ส่งหลังจากนี้ ส่วนรายการเก่าและรายการที่รอตรวจอยู่ยังใช้อัตราเดิม")
    else:
        conds, params = ["activity=?"], [name]
        if scope == "pending":
            conds.append("status='pending'")
        else:
            conds.append("status IN ('pending','approved')")
            if scope == "week":
                start, end = period_range("week")
                conds += ["created_at>=?", "created_at<?"]
                params += [start, end]
        where = " AND ".join(conds)

        before = db.execute(f"SELECT id, status, points FROM submissions WHERE {where}", params).fetchall()
        db.execute(f"UPDATE submissions SET points = amount * ? WHERE {where}", [points, *params])
        db.commit()

        ids = [r["id"] for r in before]
        after = (
            db.execute(f"SELECT * FROM submissions WHERE id IN ({','.join('?' * len(ids))})", ids).fetchall()
            if ids
            else []
        )
        old_sum = sum(r["points"] for r in before if r["status"] == "approved")
        new_sum = sum(r["points"] for r in after if r["status"] == "approved")
        n_pending = sum(1 for r in after if r["status"] == "pending")
        n_approved = len(after) - n_pending

        for r in after:
            if r["status"] == "pending":
                await _update_review_message(r)

        lines.append(
            f"คำนวณใหม่ {len(after)} รายการ (รอตรวจ {n_pending}, อนุมัติแล้ว {n_approved}) "
            f"คะแนนที่อนุมัติแล้วเปลี่ยนจาก {fmt(old_sum)} เป็น {fmt(new_sum)}"
        )

    await interaction.followup.send("\n".join(lines), ephemeral=True)


@admin.command(name="remove_activity", description="ลบกิจกรรม (ประวัติเดิมยังอยู่)")
@app_commands.autocomplete(name=activity_autocomplete)
@app_commands.checks.has_permissions(manage_guild=True)
async def remove_activity(interaction: discord.Interaction, name: str):
    cur = db.execute("DELETE FROM activities WHERE name=?", (name,))
    db.commit()
    await interaction.response.send_message("ลบแล้ว" if cur.rowcount else "ไม่พบกิจกรรม", ephemeral=True)


@admin.command(name="adjust", description="เพิ่ม/หักคะแนนด้วยมือ (ใส่ค่าติดลบเพื่อหัก)")
@app_commands.describe(category="หมวดที่จะบันทึก (ไม่ใส่ = ปรับโดยแอดมิน)")
@app_commands.autocomplete(category=category_autocomplete)
@app_commands.checks.has_permissions(manage_guild=True)
async def adjust(
    interaction: discord.Interaction,
    user: discord.Member,
    points: float,
    reason: str = "",
    category: str = ADJUST_CATEGORY,
):
    db.execute("INSERT OR IGNORE INTO players (user_id) VALUES (?)", (user.id,))
    db.execute(
        "INSERT INTO adjustments (user_id, points, reason, by_admin, category) VALUES (?,?,?,?,?)",
        (user.id, points, reason, interaction.user.id, category),
    )
    db.commit()
    await interaction.response.send_message(
        f"ปรับคะแนน {user.mention} {points:+g} | สัปดาห์นี้ {fmt(user_total(user.id, 'week'))} | "
        f"สะสม {fmt(user_total(user.id))}",
        ephemeral=True,
    )


@admin.command(name="export", description="ส่งออกคะแนนเป็นไฟล์ CSV (เปิดใน Excel ได้)")
@app_commands.describe(period="ช่วงเวลา (ไม่เลือก = สัปดาห์ที่แล้ว)")
@app_commands.choices(period=PERIOD_CHOICES)
@app_commands.checks.has_permissions(manage_guild=True)
async def export(interaction: discord.Interaction, period: Optional[app_commands.Choice[str]] = None):
    await interaction.response.defer(ephemeral=True)
    p = period.value if period else "lastweek"

    sql, params = _rows_sql(p)
    rows = db.execute(
        f"SELECT user_id, category, SUM(points) AS total FROM ({sql}) GROUP BY user_id, category", params
    ).fetchall()
    if not rows:
        await interaction.followup.send("ไม่มีข้อมูลในช่วงนี้", ephemeral=True)
        return

    categories = sorted({r["category"] for r in rows})
    per_user: dict[int, dict[str, float]] = {}
    for r in rows:
        per_user.setdefault(r["user_id"], {})[r["category"]] = r["total"]
    ordered = sorted(per_user.items(), key=lambda kv: sum(kv[1].values()), reverse=True)

    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["อันดับ", "Discord ID", "ชื่อ", "คะแนนรวม", *categories])
    for i, (uid, cats) in enumerate(ordered, 1):
        try:
            name = (await bot.fetch_user(uid)).display_name
        except discord.HTTPException:
            name = ""
        w.writerow([i, uid, name, fmt(sum(cats.values())), *[fmt(cats.get(c, 0)) for c in categories]])

    data = io.BytesIO(buf.getvalue().encode("utf-8-sig"))  # utf-8-sig เพื่อให้ Excel อ่านภาษาไทยได้
    await interaction.followup.send(
        f"ส่งออก {period_label(p)}",
        file=discord.File(data, filename=f"scores_{p}.csv"),
        ephemeral=True,
    )



# ---- แก้ไข/ยกเลิก/คืนสถานะรายการ -------------------------------------------
STATUS_ICON = {"approved": "✅", "pending": "⏳", "rejected": "❌", "cancelled": "🚫"}


async def _update_review_message(sub, footer: Optional[str] = None, remove_view: bool = False):
    """แก้ข้อความในห้องตรวจให้ตรงกับข้อมูลล่าสุด (ถ้าทำไม่ได้ก็ข้ามไป)"""
    if not sub["review_message_id"]:
        return
    try:
        channel = bot.get_channel(REVIEW_CHANNEL_ID) or await bot.fetch_channel(REVIEW_CHANNEL_ID)
        msg = await channel.fetch_message(sub["review_message_id"])
        embed = msg.embeds[0]
        for i, f in enumerate(embed.fields):
            if f.name == "จำนวน":
                embed.set_field_at(i, name=f.name, value=str(sub["amount"]), inline=f.inline)
            elif f.name == "คะแนนที่จะได้":
                embed.set_field_at(i, name=f.name, value=fmt(sub["points"]), inline=f.inline)
        if footer:
            embed.set_footer(text=footer)
        if remove_view:
            await msg.edit(embed=embed, view=None)
        else:
            await msg.edit(embed=embed)
    except (discord.HTTPException, IndexError):
        pass


async def _dm(user_id: int, text: str):
    try:
        user = await bot.fetch_user(user_id)
        await user.send(text)
    except discord.HTTPException:
        pass


def _get_submission(submission_id: int):
    return db.execute("SELECT * FROM submissions WHERE id=?", (submission_id,)).fetchone()


@admin.command(name="history", description="ดูรายการล่าสุดของผู้เล่น พร้อมเลข # สำหรับแก้ไข/ยกเลิก")
@app_commands.checks.has_permissions(manage_guild=True)
async def history(interaction: discord.Interaction, user: discord.Member):
    rows = db.execute(
        "SELECT id, category, activity, amount, points, status, created_at FROM submissions "
        "WHERE user_id=? ORDER BY id DESC LIMIT 15",
        (user.id,),
    ).fetchall()
    adjs = db.execute(
        "SELECT points, reason, category, created_at FROM adjustments WHERE user_id=? ORDER BY id DESC LIMIT 5",
        (user.id,),
    ).fetchall()

    sub_lines = [
        f"{STATUS_ICON.get(r['status'], '•')} **#{r['id']}** {thai_time(r['created_at'])} "
        f"[{r['category']}] {r['activity']} x{r['amount']} → {fmt(r['points'])}"
        for r in rows
    ] or ["ไม่มีรายการ"]
    adj_lines = [
        f"• {thai_time(a['created_at'])} {a['points']:+g} ({a['reason'] or 'ไม่ระบุเหตุผล'})" for a in adjs
    ] or ["ไม่มี"]

    embed = discord.Embed(
        title=f"ประวัติของ {user.display_name}",
        description=(
            f"สัปดาห์นี้ **{fmt(user_total(user.id, 'week'))}** | สะสม **{fmt(user_total(user.id))}**\n\n"
            "**รายการส่งคะแนน (15 ล่าสุด)**\n" + "\n".join(sub_lines)
            + "\n\n**การปรับด้วยมือ (5 ล่าสุด)**\n" + "\n".join(adj_lines)
        ),
        colour=discord.Colour.blurple(),
    )
    await interaction.response.send_message(embed=embed, ephemeral=True)


@admin.command(name="edit", description="แก้จำนวนของรายการที่ส่งไปแล้ว (คิดคะแนนใหม่ตามอัตราเดิม)")
@app_commands.describe(submission_id="เลขรายการ เช่น 12 (ดูได้จาก /admin history)", amount="จำนวนที่ถูกต้อง")
@app_commands.checks.has_permissions(manage_guild=True)
async def edit(
    interaction: discord.Interaction, submission_id: int, amount: app_commands.Range[int, 1, 10000]
):
    sub = _get_submission(submission_id)
    if sub is None:
        await interaction.response.send_message("ไม่พบรายการนี้", ephemeral=True)
        return
    if sub["status"] in ("rejected", "cancelled"):
        await interaction.response.send_message(
            "รายการนี้ถูกปฏิเสธ/ยกเลิกแล้ว ใช้ /admin approve เพื่อคืนสถานะก่อนแก้ไข", ephemeral=True
        )
        return

    rate = sub["points"] / sub["amount"]
    new_points = rate * amount
    db.execute("UPDATE submissions SET amount=?, points=? WHERE id=?", (amount, new_points, submission_id))
    db.commit()
    await _update_review_message(_get_submission(submission_id))
    await _dm(
        sub["user_id"],
        f"✏️ แอดมินแก้ไขรายการ #{submission_id} ({sub['activity']}): "
        f"x{sub['amount']} → x{amount} ({fmt(sub['points'])} → {fmt(new_points)} แต้ม)",
    )
    await interaction.response.send_message(
        f"แก้รายการ #{submission_id}: x{sub['amount']} → x{amount} "
        f"({fmt(sub['points'])} → {fmt(new_points)} แต้ม)",
        ephemeral=True,
    )


@admin.command(name="cancel", description="ยกเลิกรายการที่ส่ง/อนุมัติไปแล้ว (คะแนนจะถูกหักออก)")
@app_commands.describe(submission_id="เลขรายการ (ดูได้จาก /admin history)", reason="เหตุผล (ไม่บังคับ)")
@app_commands.checks.has_permissions(manage_guild=True)
async def cancel(interaction: discord.Interaction, submission_id: int, reason: str = ""):
    sub = _get_submission(submission_id)
    if sub is None:
        await interaction.response.send_message("ไม่พบรายการนี้", ephemeral=True)
        return
    if sub["status"] in ("cancelled", "rejected"):
        await interaction.response.send_message("รายการนี้ไม่มีคะแนนอยู่แล้ว", ephemeral=True)
        return

    db.execute(
        "UPDATE submissions SET status='cancelled', reviewed_by=? WHERE id=?",
        (interaction.user.id, submission_id),
    )
    db.commit()
    await _update_review_message(
        sub, footer=f"🚫 ยกเลิกโดย {interaction.user.display_name}", remove_view=True
    )
    await _dm(
        sub["user_id"],
        f"🚫 รายการ #{submission_id} ({sub['activity']} x{sub['amount']}) ถูกยกเลิก"
        + (f" เหตุผล: {reason}" if reason else ""),
    )
    await interaction.response.send_message(
        f"ยกเลิกรายการ #{submission_id} แล้ว (หัก {fmt(sub['points'])} แต้ม ถ้าเคยอนุมัติ)", ephemeral=True
    )


@admin.command(name="approve", description="อนุมัติ/คืนสถานะรายการ (เช่น กดปฏิเสธหรือยกเลิกผิด)")
@app_commands.describe(submission_id="เลขรายการ (ดูได้จาก /admin history)")
@app_commands.checks.has_permissions(manage_guild=True)
async def approve_cmd(interaction: discord.Interaction, submission_id: int):
    sub = _get_submission(submission_id)
    if sub is None:
        await interaction.response.send_message("ไม่พบรายการนี้", ephemeral=True)
        return
    if sub["status"] == "approved":
        await interaction.response.send_message("รายการนี้อนุมัติอยู่แล้ว", ephemeral=True)
        return

    db.execute(
        "UPDATE submissions SET status='approved', reviewed_by=? WHERE id=?",
        (interaction.user.id, submission_id),
    )
    db.commit()
    await _update_review_message(
        sub, footer=f"✅ อนุมัติโดย {interaction.user.display_name}", remove_view=True
    )
    await _dm(
        sub["user_id"],
        f"✅ รายการ #{submission_id} ({sub['activity']} x{sub['amount']}) ได้รับอนุมัติ +{fmt(sub['points'])} คะแนน",
    )
    await interaction.response.send_message(
        f"อนุมัติรายการ #{submission_id} แล้ว (+{fmt(sub['points'])} แต้ม)", ephemeral=True
    )


@admin.command(name="leaderboard_channel", description="ตั้งห้องให้บอทอัปเดตอันดับอัตโนมัติทุกวัน 23:30 น.")
@app_commands.describe(channel="ห้องที่จะโพสต์อันดับ")
@app_commands.checks.has_permissions(manage_guild=True)
async def leaderboard_channel(interaction: discord.Interaction, channel: discord.TextChannel):
    await interaction.response.defer(ephemeral=True)
    set_setting("leaderboard_channel_id", channel.id)
    del_setting("leaderboard_message_id")
    del_setting("leaderboard_message_ids")
    status = await update_leaderboard_message()
    await interaction.followup.send(
        f"ตั้งห้องอันดับเป็น {channel.mention} แล้ว ({status})\n"
        "บอทจะแก้ไขข้อความนี้ให้ตรงกับคะแนนล่าสุดทุกวันเวลา 23:30 น. (เวลาไทย)",
        ephemeral=True,
    )


@admin.command(name="leaderboard_refresh", description="อัปเดตข้อความอันดับตอนนี้เลย (ไม่ต้องรอ 23:30)")
@app_commands.checks.has_permissions(manage_guild=True)
async def leaderboard_refresh(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    await interaction.followup.send(await update_leaderboard_message(), ephemeral=True)


@admin.command(name="leaderboard_off", description="ปิดการอัปเดตอันดับอัตโนมัติ")
@app_commands.checks.has_permissions(manage_guild=True)
async def leaderboard_off(interaction: discord.Interaction):
    del_setting("leaderboard_channel_id")
    del_setting("leaderboard_message_id")
    del_setting("leaderboard_message_ids")
    await interaction.response.send_message(
        "ปิดการอัปเดตอัตโนมัติแล้ว (ข้อความเดิมในห้องยังอยู่ ลบเองได้)", ephemeral=True
    )


bot.tree.add_command(admin)


# ---------------------------------------------------------------- Errors
@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    if isinstance(error, app_commands.CommandOnCooldown):
        msg = f"ใจเย็นๆ รออีก {error.retry_after:.0f} วินาทีค่อยส่งใหม่"
    elif isinstance(error, app_commands.MissingPermissions):
        msg = "คุณไม่มีสิทธิ์ใช้คำสั่งนี้"
    else:
        print(f"Unhandled error: {error!r}")
        msg = "เกิดข้อผิดพลาด ลองใหม่อีกครั้ง"
    if interaction.response.is_done():
        await interaction.followup.send(msg, ephemeral=True)
    else:
        await interaction.response.send_message(msg, ephemeral=True)


if __name__ == "__main__":
    server_on()
    bot.run(os.getenv('DISCORD_TOKEN'))
