import argparse
import asyncio
import json
import logging
import sqlite3
import sys
from contextlib import contextmanager, closing
from datetime import datetime
from getpass import getpass
from pathlib import Path
from tempfile import TemporaryDirectory

import aiohttp
from mosdiary import MOSDiaryClient
from mosdiary.exceptions import APIHTTPException, MOSDiaryBaseException, TokenExpired

from .ai import Solver, SolverError
from .core import MSK, Grade, Homework, Snapshot, Store
from .digital import DigitalMaterial
from .fill import bridge_key, open_fill_bridge
from .menu import ChatMenu, MonitorStatus, digital_homework, homework_for
from .services import (
    MeshSession, SetupError, Telegram, TelegramError, local_settings, positive_id,
    save_session, select_student, snapshot_from_mesh, telegram_token,
)

LOG = logging.getLogger("mesh_bot")
DATA = Path("data")
SESSION = DATA / "mesh-session.json"
BRIDGE_KEY = DATA / "fill-bridge.key"
DEFAULT_POLL_SECONDS = 15
MIN_POLL_SECONDS = 10


@contextmanager
def installation_lock():
    DATA.mkdir(mode=0o700, exist_ok=True)
    with closing(sqlite3.connect(DATA / "monitor.lock", timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as error:
            raise SetupError("Закрой другой процесс бота перед запуском этой команды") from error
        yield


async def login(method: str):
    async with MOSDiaryClient() as diary:
        url, expires = await diary.start_qr_login()
        print(f"Открой ссылку на своём устройстве и подтверди вход в Mos ID:\n{url}", flush=True)

        async def code():
            return await asyncio.to_thread(getpass, "Код подтверждения Mos ID: ")

        access, refresh = await diary.wait_qr_login(
            expires, get_code=code, verification_method=method,
        )
        save_session(SESSION, access, refresh)
    print("Сессия МЭШ сохранена.")


async def monitor(telegram: Telegram, settings: dict):
    chat = positive_id(settings, "TELEGRAM_CHAT_ID", required=True)
    student = positive_id(settings, "MESH_STUDENT_ID")
    seconds = positive_id(settings, "POLL_SECONDS") or DEFAULT_POLL_SECONDS
    if not MIN_POLL_SECONDS <= seconds <= 3600:
        raise SetupError(f"Укажи POLL_SECONDS от {MIN_POLL_SECONDS} до 3600 секунд")
    if not SESSION.exists():
        if not sys.stdin.isatty():
            raise SetupError("Один раз выполни python -m mesh_bot connect для входа в МЭШ")
        await login("sms")
    try:
        tokens = json.loads(SESSION.read_text(encoding="utf-8"))
        access = tokens["aupd_token"]
        refresh = tokens["aupd_refresh_token"]
        if not all(isinstance(value, str) and value for value in (access, refresh)):
            raise ValueError
    except (ValueError, KeyError, TypeError):
        raise SetupError("Сессия повреждена. Снова выполни python -m mesh_bot login") from None

    with closing(Store(DATA / "state.sqlite3")) as store:
        async with MOSDiaryClient(aupd_token=access, aupd_refresh_token=refresh) as diary:
            status = MonitorStatus()
            menu = ChatMenu(telegram, chat, store, status, seconds)
            menu.diary_access = lambda: diary.aupd_token
            try:
                menu.solver = Solver.from_settings(telegram.session, settings)
            except SetupError as error:
                menu.solver_setup_error = str(error)
                LOG.warning("ИИ выключен: %s", error)
            polling = asyncio.create_task(poll_mesh(diary, menu, student))
            listening = asyncio.create_task(menu.listen())
            delivery = asyncio.create_task(deliver_notifications(menu))
            try:
                await asyncio.gather(polling, listening, delivery)
            finally:
                polling.cancel()
                listening.cancel()
                delivery.cancel()
                await asyncio.gather(polling, listening, delivery, return_exceptions=True)
                await menu.close()


async def poll_mesh(diary: MOSDiaryClient, menu: ChatMenu, student: int | None):
    status = menu.status
    store = menu.store
    seconds = menu.interval
    clock = asyncio.get_running_loop().time
    session = MeshSession(diary, SESSION)
    delay = seconds
    LOG.info("Частота проверок — каждые %s сек.", seconds)

    async def report(message: str):
        try:
            await menu.send(message)
        except TelegramError as error:
            LOG.warning("Статус проверки не отправлен (%s).", error.status)

    while True:
        started = clock()
        manual = status.manual_requested
        status.manual_requested = False
        status.wake.clear()
        status.checking = True
        status.next_manual = started + MIN_POLL_SECONDS
        try:
            await session.renew_if_due()
            for attempt in range(2):
                try:
                    if status.scope is None:
                        profile, status.student_account_id = await select_student(diary, student)
                        status.scope = f"{menu.preferences_scope}:{profile}"
                        status.delivery_wake.set()
                    previous = store.previous(status.scope)
                    current = await snapshot_from_mesh(diary, previous)
                    store.record(status.scope, current, menu.preferences_scope)
                    status.delivery_wake.set()
                    if previous is None:
                        LOG.info("Сохранена начальная история МЭШ.")
                    break
                except TokenExpired:
                    if attempt:
                        raise
                    await session.renew()
        except TokenExpired:
            status.expired = True
            status.result = "МЭШ просит войти заново. Останови бота и выполни connect."
            LOG.error("%s", status.result)
            await report(f"🔑 {status.result}")
            return
        except MOSDiaryBaseException as error:
            code = error.status_code if isinstance(error, APIHTTPException) else type(error).__name__
            LOG.warning("Ошибка проверки МЭШ (%s). Повторим позже.", code)
            minimum = 60 if code == 429 else seconds
            delay = min(max(delay * 2, minimum), max(seconds, 600))
            status.next_manual = clock() + delay
            status.result = "Не удалось обновить МЭШ. Доступны данные последней успешной проверки."
        else:
            delay = seconds
            status.result = "Данные МЭШ обновлены."
        finally:
            status.checking = False

        if manual:
            await report(status.result)

        wait = max(1, delay - (clock() - started), status.next_manual - clock())
        try:
            await asyncio.wait_for(status.wake.wait(), timeout=wait)
        except TimeoutError:
            pass


async def deliver_notifications(menu: ChatMenu):
    status = menu.status
    delay = 2
    while True:
        await status.delivery_wake.wait()
        status.delivery_wake.clear()
        if status.scope is None:
            continue
        try:
            await menu.store.deliver(status.scope, menu.send)
        except TelegramError as error:
            LOG.warning("Ошибка отправки Telegram (%s). Уведомления остаются в очереди.", error.status)
            await asyncio.sleep(max(delay, error.retry_after + 1))
            delay = min(delay * 2, 60)
            status.delivery_wake.set()
        else:
            delay = 2


async def demo():
    now = datetime.now(MSK)
    stamp = now.isoformat()
    today = now.date().isoformat()
    initial = Snapshot(averages={"algebra": "4.20", "history": "4.67"})
    changed = Snapshot(
        grades={
            "1": Grade("Алгебра", "algebra", today, "5", 2, "Контрольная", created=stamp),
            "2": Grade("История", "history", today, "3", 1, "Ответ на уроке", created=stamp),
        },
        homework={
            "1": Homework(
                "Алгебра", today, "Решить задачи № 24 и 25.", created=stamp,
                digital_materials=[DigitalMaterial("Тест по алгебре")],
            ),
        },
        averages={"algebra": "4.40", "history": "4.25"},
    )

    async def show(message: str):
        print(f"{message}\n")

    with TemporaryDirectory() as directory:
        with closing(Store(Path(directory) / "demo.sqlite3")) as store:
            store.record("demo", initial)
            store.record("demo", changed)
            await store.deliver("demo", show)
            await show(homework_for(changed, "/today", now.date()))
            await show(digital_homework(changed, now.date(), "")[0])


async def main():
    parser = argparse.ArgumentParser(description="Уведомления МЭШ в Telegram")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, description in (
        ("pair", "привязать личный чат Telegram"),
        ("run", "запустить мониторинг"),
        ("demo", "показать примеры без подключения"),
        ("check-ai", "проверить ИИ одним запросом с тестовым вопросом"),
        ("bridge-key", "получить ключ локального расширения"),
        ("fill-bridge", "запустить локальное автозаполнение ЦДЗ"),
    ):
        commands.add_parser(name, help=description)
    auth = commands.add_parser("connect", aliases=["login"], help="один раз подключить МЭШ через Mos ID")
    auth.add_argument("--verification", choices=["sms", "email", "flash_call"], default="sms")
    args = parser.parse_args()
    if args.command == "demo":
        await demo()
        return
    if args.command in {"connect", "login"}:
        with installation_lock():
            await login(args.verification)
        return
    if args.command == "bridge-key":
        print(bridge_key(BRIDGE_KEY))
        return
    settings = local_settings()
    if args.command == "fill-bridge":
        async with aiohttp.ClientSession() as session:
            solver = Solver.from_settings(session, settings)
            if solver is None:
                raise SetupError("Сначала включи ИИ в .env")
            async with open_fill_bridge(solver, BRIDGE_KEY):
                print("Локальное автозаполнение ЦДЗ запущено.", flush=True)
                await asyncio.Event().wait()
        return
    if args.command == "check-ai":
        async with aiohttp.ClientSession() as session:
            solver = Solver.from_settings(session, settings)
            if solver is None:
                raise SetupError("Сначала включи ИИ в .env")
            print(await solver.solve("Сколько будет 2 + 2?"))
        return
    token = telegram_token(settings)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=35)) as session:
        telegram = Telegram(session, token)
        if args.command == "pair":
            chat = await telegram.pair()
            print(f"Добавь в .env строку TELEGRAM_CHAT_ID={chat}")
            return
        with installation_lock():
            await monitor(telegram, settings)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Бот остановлен.")
    except (SetupError, SolverError, TelegramError) as error:
        raise SystemExit(str(error)) from None
    except TimeoutError:
        raise SystemExit("Время ожидания вышло. Запусти команду повторно.") from None
    except MOSDiaryBaseException as error:
        raise SystemExit(f"Ошибка МЭШ ({type(error).__name__}). Проверь вход и повтори команду.") from None
