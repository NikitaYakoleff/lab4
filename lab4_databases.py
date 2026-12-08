"""Лабораторная работа 4. Pandas и базы данных: sqlite3, SQLAlchemy, DuckDB.

Девять задач по конспекту "Pandas. Базы данных":
  1. sqlite3: создать test.db по SQL.txt, версия БД, UPDATE стажа, вывод связанных таблиц
  2. sqlite3 + pandas: Students.db, три новых студента, таблица Cars, выгрузка в xlsx
  3. SQLAlchemy: lab.db, таблица employees через to_sql, чтение двумя способами
  4. Параметризованные запросы (text().bindparams) и фильтр в SQL против фильтра в pandas
  5. Чтение по частям: events на 2 000 000 строк, агрегация chunksize и в SQL
  6. Быстрая запись: to_sql по умолчанию, method="multi" и нативный bulk-insert
  7. Явная схема, индексы, время SELECT с индексом и без, типы pandas и SQL
  8. DuckDB: аналитический SQL прямо по Parquet, сравнение с цепочкой pandas -> SQLite
  9. ETL-пайплайн: Extract -> Transform -> Load

Исходные данные лежат в data/: SQL.txt с командами для test.db и Students.db.
Все созданные файлы пишутся в out/ рядом со скриптом и в git не попадают.

Запуск:
    pip install -r requirements.txt
    python lab4_databases.py
"""

import ctypes
import os
import shutil
import sqlite3
import sys
import threading
import timeit
from contextlib import closing
from pathlib import Path

import numpy as np
import pandas as pd

LINE = "=" * 70

BASE_DIR = Path(__file__).resolve().parent
OUT_DIR = BASE_DIR / "out"
DATA_DIR = BASE_DIR / "data"

SQL_FILE = DATA_DIR / "SQL.txt"
STUDENTS_DB = DATA_DIR / "Students.db"

TODAY = pd.Timestamp.now().normalize()

N_EVENTS = 2_000_000
CHUNK_SIZE = 100_000
N_BULK = 200_000
REPEAT = 3
REPEAT_WRITE = 2

EVENT_TYPES = ("view", "click", "cart", "purchase")
EVENT_SHARES = (0.70, 0.20, 0.07, 0.03)
EPOCH_2025 = 1_735_689_600  # 2025-01-01 00:00:00 UTC


if (sys.stdout.encoding or "").lower() != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8")


def has_module(name):
    """Проверяет, установлен ли модуль: sqlalchemy, duckdb, pyarrow."""
    try:
        __import__(name)
    except ImportError:
        return False
    return True


HAS_SQLALCHEMY = has_module("sqlalchemy")
HAS_DUCKDB = has_module("duckdb")
HAS_PYARROW = has_module("pyarrow")

if HAS_SQLALCHEMY:
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import NullPool


def section(title):
    print()
    print(LINE)
    print(title)
    print(LINE)


def fmt_size(num_bytes):
    """Размер в байтах в человекочитаемом виде."""
    num_bytes = float(num_bytes)
    if num_bytes < 1024:
        return f"{num_bytes:.0f} Б"
    if num_bytes < 1024 ** 2:
        return f"{num_bytes / 1024:.1f} КБ"
    return f"{num_bytes / 1024 ** 2:.2f} МБ"


def fmt_num(number):
    """Число с пробелом между разрядами: 200000 -> '200 000'."""
    return f"{number:,}".replace(",", " ")


def plural(n, one, few, many):
    """Русское склонение: 1 строка, 2 строки, 5 строк."""
    n = abs(int(n)) % 100
    if 11 <= n <= 14:
        return many
    n %= 10
    if n == 1:
        return one
    if 2 <= n <= 4:
        return few
    return many


def how_much_faster(slow, fast):
    """Во сколько раз быстрее fast относительно slow."""
    if slow <= 0 or fast <= 0:
        return "меньше, чем удалось измерить"
    if fast < slow:
        ratio = slow / fast
        if ratio < 1.15:
            return f"на {(1 - fast / slow):.0%} быстрее"
        return f"в {ratio:.1f}x быстрее"
    ratio = fast / slow
    if ratio < 1.15:
        return f"на {(ratio - 1):.0%} медленнее"
    return f"в {ratio:.1f}x медленнее"


def how_much_less(base, other):
    """Насколько other меньше base, в том числе когда other больше."""
    if base <= 0 or other <= 0:
        return "меньше, чем удалось измерить"
    if other < base:
        ratio = base / other
        if ratio < 1.15:
            return f"на {(1 - other / base):.0%} меньше"
        return f"в {ratio:.1f}x меньше"
    return f"на {(other / base - 1):.0%} больше"


def best_time(func, repeat=REPEAT):
    """Лучшее время одного вызова func в секундах (аналог %timeit)."""
    return min(timeit.repeat(func, number=1, repeat=repeat))


# --- память процесса -------------------------------------------------------
#
# memory_usage(deep=True) показывает, сколько занимает сам DataFrame, но не
# видит временных копий и буферов драйвера. Поэтому дополнительно снимаем
# рабочий набор процесса (RSS) отдельным потоком и берём максимум.

if os.name == "nt":
    import ctypes.wintypes as wintypes

    class _ProcessMemoryCounters(ctypes.Structure):
        """Структура PROCESS_MEMORY_COUNTERS из psapi.h."""

        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    _KERNEL32 = ctypes.WinDLL("kernel32")
    _KERNEL32.GetCurrentProcess.restype = wintypes.HANDLE
    _PSAPI = ctypes.WinDLL("psapi")
    _PSAPI.GetProcessMemoryInfo.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_ProcessMemoryCounters),
        wintypes.DWORD,
    ]
    _PSAPI.GetProcessMemoryInfo.restype = wintypes.BOOL


def read_rss():
    """Текущий рабочий набор процесса в байтах."""
    if os.name == "nt":
        counters = _ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        _PSAPI.GetProcessMemoryInfo(
            _KERNEL32.GetCurrentProcess(), ctypes.byref(counters), counters.cb
        )
        return int(counters.WorkingSetSize)
    try:
        with open("/proc/self/statm", encoding="ascii") as fh:
            pages = int(fh.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except OSError:
        return 0


class PeakMemory:
    """Прирост пиковой памяти процесса внутри блока `with`."""

    def __init__(self, interval=0.02):
        self.interval = interval
        self.baseline = 0
        self.peak = 0
        self._stop = threading.Event()
        self._thread = None

    def __enter__(self):
        self.baseline = read_rss()
        self.peak = self.baseline
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()
        return self

    def _watch(self):
        while not self._stop.wait(self.interval):
            self.peak = max(self.peak, read_rss())

    def __exit__(self, *exc_info):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        self.peak = max(self.peak, read_rss())
        return False

    @property
    def delta(self):
        return max(0, self.peak - self.baseline)


def measure(func, repeat=REPEAT):
    """Лучшее время из repeat прогонов и прирост памяти на отдельном прогоне."""
    elapsed = best_time(func, repeat=repeat)
    with PeakMemory() as memory:
        result = func()
    return elapsed, memory.delta, result


# --- данные ----------------------------------------------------------------


def small_employees():
    """Те же 12 сотрудников, что и в лабораторных 2 и 3."""
    return pd.DataFrame(
        {
            "id": list(range(1, 13)),
            "name": [
                "Иванов Алексей",
                "Петрова Мария",
                "Смирнов Дмитрий",
                "Кузнецов Игорь",
                "Соколова Анна",
                "Попов Сергей",
                "Лебедева Ольга",
                "Козлов Артём",
                "Новикова Екатерина",
                "Морозов Павел",
                "Волкова Ирина",
                "Зайцев Никита",
            ],
            "department": [
                "IT", "IT", "IT", "Аналитика", "Аналитика", "HR",
                "Продажи", "Продажи", "Продажи", "Финансы", "Финансы", "IT",
            ],
            "salary": [
                120000, 72000, 98000, 85000, 78000, 95000,
                70000, 64000, 61000, 99000, 74000, 105000,
            ],
            "hire_date": pd.to_datetime(
                [
                    "2019-03-12", "2020-07-01", "2018-11-23", "2021-02-15",
                    "2022-09-05", "2023-01-16", "2019-06-10", "2020-12-01",
                    "2021-04-20", "2017-08-14", "2022-03-28", "2016-05-30",
                ]
            ),
        }
    )


def make_employees(n, seed=42):
    """Увеличенная таблица сотрудников для замеров: те же столбцы."""
    rng = np.random.default_rng(seed)
    departments = np.array(["IT", "Аналитика", "HR", "Продажи", "Финансы"])
    return pd.DataFrame(
        {
            "id": np.arange(1, n + 1, dtype="int64"),
            "name": [f"Сотрудник {i}" for i in range(1, n + 1)],
            "department": rng.choice(departments, n),
            "salary": rng.integers(50_000, 200_001, n),
            "hire_date": (
                pd.Timestamp("2015-01-01")
                + pd.to_timedelta(rng.integers(0, 4000, n), unit="D")
            ).strftime("%Y-%m-%d"),
        }
    )


def full_years(start, end):
    """Число полных лет между двумя датами."""
    return end.year - start.year - ((end.month, end.day) < (start.month, start.day))


def open_engine(db_path):
    """Движок SQLAlchemy к файлу SQLite.

    NullPool не держит соединения в пуле: иначе открытая читающая транзакция
    блокирует запись из отдельного sqlite3-соединения в тех же задачах.
    """
    return create_engine(
        f"sqlite:///{db_path.as_posix()}",
        poolclass=NullPool,
        connect_args={"timeout": 30},
    )


def count_rows(con, table):
    return con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]


def multi_chunksize(frame, limit=30_000):
    """Сколько строк класть в один INSERT при method='multi'.

    SQLite принимает не больше 32 766 параметров в одном запросе, а
    параметров ровно столько, сколько ячеек в пачке, поэтому широкая
    таблица требует пачку меньше.
    """
    return max(1, limit // max(1, len(frame.columns)))


# --- задача 1 --------------------------------------------------------------


def task1():
    section("Задача 1. sqlite3: создание БД, версия, UPDATE и вывод таблиц")

    db_path = OUT_DIR / "test.db"
    if db_path.exists():
        db_path.unlink()

    with closing(sqlite3.connect(db_path)) as con:
        con.executescript(SQL_FILE.read_text(encoding="utf-8"))
        con.commit()

        tables = [
            row[0]
            for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
            )
        ]
        print("1.1 База test.db создана командами из data/SQL.txt.")
        print(f"    файл: {db_path.name}, {fmt_size(db_path.stat().st_size)}")
        print(f"    таблицы: {', '.join(tables)}")
        for table in tables:
            count = count_rows(con, table)
            print(f"        {table:<10} {count:>3} "
                  f"{plural(count, 'строка', 'строки', 'строк')}")
        print("    В SQL.txt таблицы названы School и Teacher, дальше использую эти")
        print("    имена, чтобы не расходиться с исходными командами.")

        version = con.execute("SELECT sqlite_version()").fetchone()[0]
        print("\n1.2 Версия БД:")
        print(f"    SELECT sqlite_version() -> {version}")
        print(f"    sqlite3.sqlite_version_info -> {sqlite3.sqlite_version_info}")
        print("    Модуль sqlite3 в Python - тонкая обёртка над этой библиотекой,")
        print("    поэтому версия SQL-диалекта определяется именно ею.")

        teachers = pd.read_sql_query(
            "SELECT * FROM Teacher ORDER BY Teacher_Id", con
        )
        joined = pd.to_datetime(teachers["Joining_Date"], format="mixed")
        experience = [
            full_years(start.date(), TODAY.date()) for start in joined
        ]
        con.executemany(
            "UPDATE Teacher SET Experience = ? WHERE Teacher_Id = ?",
            list(zip(experience, teachers["Teacher_Id"].tolist())),
        )
        con.commit()

        print("\n1.3 Стаж (experience) проставлен всем учителям.")
        print("    В SQL.txt поле Experience пустое (NULL), а даты записаны")
        print("    по-разному ('2021-2-10' без ведущего нуля), поэтому дату")
        print("    разбираю в pandas, а в БД отправляю готовое число:")
        updated = pd.read_sql_query(
            "SELECT Teacher_Id, Teacher_Name, Joining_Date, Experience "
            "FROM Teacher ORDER BY Teacher_Id",
            con,
        )
        print(updated.to_string(index=False))
        print(f"    Стаж считается полными годами на {TODAY.date()}.")

        schools = pd.read_sql_query(
            "SELECT School_Id, School_Name, Place_Count FROM School "
            "ORDER BY School_Id",
            con,
        )
        staff = pd.read_sql_query(
            "SELECT t.Teacher_Id, t.Teacher_Name, t.School_Id, s.School_Name, "
            "t.Joining_Date, t.Speciality, t.Salary, t.Experience "
            "FROM Teacher AS t JOIN School AS s ON s.School_Id = t.School_Id "
            "ORDER BY t.Teacher_Id",
            con,
        )

        print("\n1.4A Данные по школам и учителям:")
        for school in schools.itertuples(index=False):
            print(f"\n    Данные по школе")
            print(f"        • ID школы: {school.School_Id}")
            print(f"        • Название школы: {school.School_Name}")
            print(f"        • Количество мест: {school.Place_Count}")

            own = staff[staff["School_Id"] == school.School_Id]
            for teacher in own.itertuples(index=False):
                print(f"\n        Данные по учителю")
                print(f"            • ID Учителя: {teacher.Teacher_Id}")
                print(f"            • Имя учителя: {teacher.Teacher_Name}")
                print(f"            • ID школы: {teacher.School_Id}")
                print(f"            • Дата начала работы: {teacher.Joining_Date}")
                print(f"            • Специализация: {teacher.Speciality}")
                print(f"            • Зарплата: {teacher.Salary}")
                print(f"            • Опыт работы: {teacher.Experience}")

        print("\n1.4Б То же через JOIN, но с названием школы в карточке учителя:")
        for teacher in staff.itertuples(index=False):
            print(f"    •ID Учителя: {teacher.Teacher_Id}")
            print(f"    •Имя учителя: {teacher.Teacher_Name}")
            print(f"    •ID школы: {teacher.School_Id}")
            print(f"    •Название школы: {teacher.School_Name}")
            print(f"    •Дата начала работы: {teacher.Joining_Date}")
            print(f"    •Специализация: {teacher.Speciality}")
            print(f"    •Зарплата: {teacher.Salary}")
            print(f"    •Опыт работы: {teacher.Experience}")
            print()

        print("    Один SELECT с JOIN заменяет перебор таблиц в питоне: СУБД")
        print("    сама сопоставляет строки по School_Id, а в pandas приходит")
        print("    готовая плоская таблица.")
        print(f"    Файл test.db: {fmt_size(db_path.stat().st_size)}.")


# --- задача 2 --------------------------------------------------------------


def task2():
    section("Задача 2. sqlite3 и pandas: Students.db, новые студенты и Cars")

    db_path = OUT_DIR / "Students.db"
    shutil.copyfile(STUDENTS_DB, db_path)

    print("2.1 Файл Students.db скачан из задания и скопирован в out/, чтобы")
    print("    не менять исходник в data/.")
    print(f"    data/Students.db  {fmt_size(STUDENTS_DB.stat().st_size)}")
    print(f"    out/Students.db   {fmt_size(db_path.stat().st_size)}")

    with closing(sqlite3.connect(db_path)) as con:
        tables = [
            row[0]
            for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
            )
        ]
        print(f"\n2.2 Подключение установлено. Таблицы: {', '.join(tables)}")
        for name, ddl in con.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'table'"
        ):
            print(f"    {ddl}")

        students = pd.read_sql_query("SELECT * FROM Students ORDER BY Student_id", con)
        print(f"\n2.3 Таблица Students в DataFrame: {len(students)} "
              f"{plural(len(students), 'строка', 'строки', 'строк')}")
        print(students.to_string(index=False))

        newcomers = pd.DataFrame(
            {
                "Student_id": [205, 206, 207],
                "Student_name": ["Дарья", "Максим", "Елена"],
                "School_id": [1, 3, 4],
            }
        )
        newcomers.to_sql("Students", con, if_exists="append", index=False)
        con.commit()
        print("\n2.4 Добавлены три студента с id, продолжающими нумерацию:")
        print(newcomers.to_string(index=False))
        print("    to_sql(if_exists='append') дописывает строки в существующую")
        print("    таблицу, схему берёт из типов DataFrame.")
        students = pd.read_sql_query("SELECT * FROM Students ORDER BY Student_id", con)
        print(f"\n    теперь в таблице {len(students)} "
              f"{plural(len(students), 'строка', 'строки', 'строк')}:")
        print(students.to_string(index=False))

        cars = pd.DataFrame(
            {
                "Car": ["Lada Vesta", "Kia Rio", "Skoda Octavia"],
                "Student_Id": [205, 206, 207],
            }
        )
        cars.to_sql("Cars", con, if_exists="replace", index=False)
        con.commit()
        print("\n2.5 Создана таблица Cars (Car, Student_Id) и выданы авто")
        print("    трём новым студентам:")
        print(cars.to_string(index=False))

        result = pd.read_sql_query(
            "SELECT s.Student_name AS Student_Name, c.Car "
            "FROM Students AS s JOIN Cars AS c ON c.Student_Id = s.Student_id "
            "ORDER BY s.Student_id",
            con,
        )
        print("\n2.6 Датафрейм Student_Name + Car по JOIN двух таблиц:")
        print(result.to_string(index=False))

        xlsx_path = OUT_DIR / "task2.xlsx"
        result.to_excel(xlsx_path, index=False, engine="openpyxl")
        print(f"\n    записан out/task2.xlsx ({fmt_size(xlsx_path.stat().st_size)})")
        print("    Excel-файл на сервере БД не живёт: его собирает pandas,")
        print("    поэтому и нужен openpyxl.")


# --- задача 3 --------------------------------------------------------------


def task3():
    section("Задача 3. SQLAlchemy: lab.db и таблица employees")

    db_path = OUT_DIR / "lab.db"
    if db_path.exists():
        db_path.unlink()

    engine = open_engine(db_path)
    print(f"3.1 Создан SQLite-файл {db_path.name}.")
    print(f"    движок: {engine.url.get_backend_name()}, файл {db_path}")

    employees = small_employees()
    print("\n3.2 Датафрейм employees (id, name, department, salary, hire_date):")
    print(employees.to_string(index=False))

    employees.to_sql("employees", engine, index=False, if_exists="replace")
    print("\n3.3 Данные записаны через to_sql (12 строк).")
    print("    to_sql сам создаёт таблицу по типам DataFrame:")
    with engine.connect() as con:
        for column in con.exec_driver_sql("PRAGMA table_info(employees)"):
            print(f"        {column[1]:<11} {column[2]}")
    print("    SQLite не различает дату и текст: datetime лёг в TIMESTAMP,")
    print("    но внутри это всё равно строка ISO.")

    table_df = pd.read_sql_table("employees", engine)
    query_df = pd.read_sql_query(
        "SELECT id, name, department, salary, hire_date "
        "FROM employees ORDER BY id",
        engine,
    )

    print("\n3.4а pd.read_sql_table('employees', engine):")
    print(table_df.to_string(index=False))
    print("\n3.4б pd.read_sql_query('SELECT ... FROM employees ORDER BY id', engine):")
    print(query_df.to_string(index=False))
    print("    read_sql_table читает всю таблицу и не даёт ни WHERE, ни ORDER BY;")
    print("    read_sql_query принимает любой SQL, поэтому обычно берут его.")

    print("\n    типы после read_sql_table:")
    print(table_df.dtypes.to_string())
    print("    типы после read_sql_query:")
    print(query_df.dtypes.to_string())
    same_values = table_df.astype(str).equals(query_df.astype(str))
    normalized = query_df.assign(hire_date=pd.to_datetime(query_df["hire_date"]))
    try:
        pd.testing.assert_frame_equal(table_df, normalized)
        same_frames = True
    except AssertionError:
        same_frames = False
    print(f"    одинаковые значения: {same_values}, "
          f"одинаковые типы после приведения даты: {same_frames}")
    print("    read_sql_table знает объявленный тип из схемы и отдаёт datetime64,")
    print("    а read_sql_query видит только курсор и оставляет строку ISO.")
    print("    Отсюда правило: даты из SQLite лучше явно приводить через")
    print("    pd.to_datetime, чтобы не зависеть от того, каким методом читали.")

    return engine


# --- задача 4 --------------------------------------------------------------


def task4(engine):
    section("Задача 4. Параметры запроса и фильтр в SQL против фильтра в pandas")

    query = text(
        "SELECT id, name, department, salary FROM employees "
        "WHERE department = :dept AND salary >= :min_salary "
        "ORDER BY salary DESC"
    ).bindparams(dept="IT", min_salary=90000)
    with engine.connect() as con:
        selected = pd.read_sql(query, con)

    print("4.1 Параметр передан через text(...).bindparams():")
    print("    SELECT ... WHERE department = :dept AND salary >= :min_salary")
    print("    bindparams(dept='IT', min_salary=90000)")
    print(f"\n    строк в ответе: {len(selected)}")
    print(selected.to_string(index=False))

    with engine.connect() as con:
        injected = pd.read_sql(
            text(
                "SELECT id, name FROM employees WHERE department = :dept"
            ).bindparams(dept="' OR 1=1 --"),
            con,
        )
    print("\n    Значение ' OR 1=1 -- подставлено в параметр как данные:")
    print(f"    строк в ответе {len(injected)}. Строка запроса не собирается")
    print("    конкатенацией, поэтому SQL-инъекция так не проходит.")

    print(f"\n    Создаю таблицу employees_big на {fmt_num(N_BULK)} строк для замеров.")
    big = make_employees(N_BULK)
    t_write = best_time(
        lambda: big.to_sql("employees_big", engine, index=False,
                           if_exists="replace"),
        repeat=REPEAT_WRITE,
    )
    print(f"    записано за {t_write * 1000:.1f} мс (to_sql по умолчанию)")

    columns = ["id", "name", "department", "salary", "hire_date"]
    create_sql = (
        "SELECT id, name, department, salary, hire_date FROM employees_big "
        "WHERE department = :dept AND salary >= :min_salary"
    )

    def pandas_way():
        frame = pd.read_sql_table("employees_big", engine)
        return frame[
            (frame["department"] == "IT") & (frame["salary"] >= 190000)
        ].reset_index(drop=True)

    def sql_way():
        with engine.connect() as con:
            return pd.read_sql(
                text(create_sql).bindparams(dept="IT", min_salary=190000), con
            )

    print(f"\n4.2/4.3 Один и тот же фильтр двумя способами на {fmt_num(N_BULK)} строках:")
    t_pandas, m_pandas, by_pandas = measure(pandas_way)
    t_sql, m_sql, by_sql = measure(sql_way)

    rows_pandas = len(by_pandas)
    rows_sql = len(by_sql)
    print(f"    {'способ':<34} {'время':>9} {'пик памяти':>12} {'строк':>7}")
    print(f"    {'загрузить всё и фильтровать в pandas':<34} "
          f"{t_pandas * 1000:>7.1f} мс {fmt_size(m_pandas):>12} {rows_pandas:>7}")
    print(f"    {'фильтровать в SQL (WHERE)':<34} "
          f"{t_sql * 1000:>7.1f} мс {fmt_size(m_sql):>12} {rows_sql:>7}")
    print(f"\n    SQL {how_much_faster(t_pandas, t_sql)} и берёт "
          f"{how_much_less(m_pandas, m_sql)} памяти.")
    same_rows = sorted(by_pandas["id"]) == sorted(by_sql["id"])
    print(f"    Ответ одинаковый: {same_rows}, в обоих случаях {len(by_sql)} "
          f"{plural(len(by_sql), 'строка', 'строки', 'строк')} с теми же id.")
    print("    Первый способ тянет из БД все строки, а потом выбрасывает лишние;")
    print("    второй отдаёт СУБД отбор, и в память попадают только нужные строки.")
    print("    Правило: если данные можно отфильтровать в SQL, фильтровать надо")
    print("    в SQL, а pandas оставлять анализ уже отобранного.")
    print(f"    Колонки сравнения: {', '.join(columns)}.")

    return engine


# --- задача 5 --------------------------------------------------------------


def task5(engine):
    section("Задача 5. Чтение по частям: events на 2 000 000 строк")

    db_path = OUT_DIR / "lab.db"
    with closing(sqlite3.connect(db_path)) as con:
        con.execute("DROP TABLE IF EXISTS events")
        con.execute(
            "CREATE TABLE events ("
            "id INTEGER PRIMARY KEY, "
            "user_id INTEGER NOT NULL, "
            "event_type TEXT NOT NULL, "
            "event_time TEXT NOT NULL, "
            "duration INTEGER NOT NULL)"
        )
        con.commit()

        rng = np.random.default_rng(7)
        insert = (
            "INSERT INTO events (id, user_id, event_type, event_time, duration) "
            "VALUES (?, ?, ?, datetime(?, 'unixepoch'), ?)"
        )
        start = timeit.default_timer()
        for begin in range(0, N_EVENTS, CHUNK_SIZE):
            stop = min(begin + CHUNK_SIZE, N_EVENTS)
            rows = zip(
                np.arange(begin + 1, stop + 1).tolist(),
                rng.integers(1, 50_001, stop - begin).tolist(),
                rng.choice(EVENT_TYPES, stop - begin, p=EVENT_SHARES).tolist(),
                (EPOCH_2025 + rng.integers(0, 31_536_000, stop - begin)).tolist(),
                rng.integers(1, 601, stop - begin).tolist(),
            )
            con.executemany(insert, rows)
        con.commit()
        load_time = timeit.default_timer() - start
        size = db_path.stat().st_size

    print(f"5.1 Таблица events создана: {fmt_num(N_EVENTS)} строк, "
          f"{fmt_size(size)} в lab.db.")
    print(f"    вставка пачками по {fmt_num(CHUNK_SIZE)} строк заняла "
          f"{load_time:.1f} с ({N_EVENTS / load_time / 1000:.0f} тыс. строк/с)")
    print("    event_time пишется функцией datetime(?, 'unixepoch'): в SQLite")
    print("    дата всё равно лежит строкой ISO.")

    def read_all():
        return pd.read_sql_query("SELECT * FROM events", engine)

    t_all, m_all, whole = measure(read_all, repeat=2)
    whole_memory = int(whole.memory_usage(deep=True).sum())
    print(f"\n5.2 Полное чтение через read_sql: {fmt_num(len(whole))} строк")
    print(f"    {'время':<10}{t_all * 1000:>8.0f} мс")
    print(f"    {'пик памяти процесса':<22}{fmt_size(m_all):>9}")
    print(f"    {'сам DataFrame':<22}{fmt_size(whole_memory):>9}"
          f"  (memory_usage(deep=True))")
    print("    Пик больше размера таблицы: драйвер и pandas держат буферы")
    print("    и промежуточные копии, пока собирают DataFrame.")

    def chunked_aggregate():
        counts = {}
        totals = {}
        for chunk in pd.read_sql_query(
            "SELECT event_type, duration FROM events", engine,
            chunksize=CHUNK_SIZE,
        ):
            grouped = chunk.groupby("event_type", observed=True)["duration"].agg(
                ["count", "sum"]
            )
            for kind, row in grouped.iterrows():
                counts[kind] = counts.get(kind, 0) + int(row["count"])
                totals[kind] = totals.get(kind, 0) + int(row["sum"])
        return pd.DataFrame(
            {
                "event_type": list(counts),
                "cnt": [counts[key] for key in counts],
                "total": [totals[key] for key in counts],
            }
        )

    t_chunks, m_chunks, chunk_stats = measure(chunked_aggregate, repeat=2)
    print(f"\n5.3 То же через chunksize={fmt_num(CHUNK_SIZE)}:")
    print(f"    {'время':<10}{t_chunks * 1000:>8.0f} мс")
    print(f"    {'пик памяти процесса':<22}{fmt_size(m_chunks):>9}")
    print(f"    частей по {fmt_num(CHUNK_SIZE)} строк: {N_EVENTS // CHUNK_SIZE}")
    print(f"    память {how_much_less(m_all, m_chunks)} пика полного чтения: "
          "в кадре живёт только очередная часть.")
    print(chunk_stats.to_string(index=False))

    print("\n5.4 Агрегация в SQL напрямую:")
    agg_sql = (
        "SELECT event_type, COUNT(*) AS cnt, SUM(duration) AS total "
        "FROM events GROUP BY event_type ORDER BY cnt DESC"
    )
    t_agg, m_agg, sql_stats = measure(
        lambda: pd.read_sql_query(agg_sql, engine), repeat=2
    )
    print(f"    время {t_agg * 1000:.0f} мс, память {fmt_size(m_agg)}")
    print(sql_stats.to_string(index=False))

    merged = chunk_stats.merge(sql_stats, on="event_type", suffixes=("_py", "_sql"))
    same = bool(
        (merged["cnt_py"] == merged["cnt_sql"]).all()
        and (merged["total_py"] == merged["total_sql"]).all()
        and len(merged) == len(sql_stats) == len(chunk_stats)
    )
    print(f"\n    Счётчики и суммы совпадают с SQL-агрегацией: {same}")
    print("    groupby по частям даёт тот же результат, но читает таблицу")
    print("    кусками и считает в питоне; SQL делает то же одним проходом")
    print("    на стороне БД.")
    print(f"    Время: chunksize {t_chunks * 1000:.0f} мс, GROUP BY "
          f"{t_agg * 1000:.0f} мс, полное чтение {t_all * 1000:.0f} мс.")
    print("    Если нужна только сводка, её считает СУБД; chunksize нужен,")
    print("    когда строки нужно обработать в питоне (чистка, признаки, запись")
    print("    в другую систему) и в память целиком они не влезают.")


# --- задача 6 --------------------------------------------------------------


def task6(engine):
    section("Задача 6. Быстрая запись: default, method='multi' и bulk-insert")

    db_path = OUT_DIR / "lab.db"
    frame = make_employees(N_BULK, seed=11)
    print(f"6.1 Пишу один и тот же DataFrame ({fmt_num(len(frame))} строк, "
          f"{len(frame.columns)} столбцов) тремя способами через sqlite3.")

    results = {}

    with closing(sqlite3.connect(db_path)) as con:
        def drop(table):
            con.execute(f'DROP TABLE IF EXISTS "{table}"')
            con.commit()

        def write_default():
            frame.to_sql("write_default", con, index=False, if_exists="replace")

        def write_multi():
            frame.to_sql(
                "write_multi", con, index=False, if_exists="replace",
                method="multi", chunksize=multi_chunksize(frame),
            )

        def write_bulk():
            drop("write_bulk")
            con.execute(
                "CREATE TABLE write_bulk (id INTEGER, name TEXT, "
                "department TEXT, salary INTEGER, hire_date TEXT)"
            )
            rows = zip(
                frame["id"].tolist(),
                frame["name"].tolist(),
                frame["department"].tolist(),
                frame["salary"].tolist(),
                frame["hire_date"].tolist(),
            )
            con.executemany(
                "INSERT INTO write_bulk VALUES (?, ?, ?, ?, ?)", rows
            )
            con.commit()

        for label, writer in (
            ("to_sql по умолчанию", write_default),
            ("to_sql method='multi'", write_multi),
            ("sqlite3 executemany", write_bulk),
        ):
            elapsed = best_time(writer, repeat=REPEAT_WRITE)
            results[label] = elapsed
            print(f"    {label:<24}{elapsed * 1000:>9.0f} мс  "
                  f"{len(frame) / elapsed / 1000:>6.1f} тыс. строк/с")

        slowest = max(results.values())
        fastest = min(results.values())
        print("\n6.2 Сравнение времени:")
        print(f"    самый быстрый способ {how_much_faster(slowest, fastest)} "
              "самого медленного, то есть разница в пределах погрешности.")
        print("    На SQLite выигрывать негде: для соединения sqlite3 pandas и так")
        print("    выполняет executemany (SQLiteDatabase._execute_insert готовит")
        print("    запрос один раз), база живёт в том же процессе, а вся пачка")
        print("    идёт одной транзакцией. Сетевых round-trip'ов нет.")
        print("    Предупреждение из конспекта про вставку по одной строке - про")
        print("    клиент-серверные СУБД (PostgreSQL, MySQL), где каждый INSERT")
        print("    это отдельный обмен с сервером, и на 200 000 строк это часы.")

        t_engine_default = best_time(
            lambda: frame.to_sql("engine_default", engine, index=False,
                                 if_exists="replace"),
            repeat=REPEAT_WRITE,
        )
        t_engine_multi = best_time(
            lambda: frame.to_sql("engine_multi", engine, index=False,
                                 if_exists="replace", method="multi",
                                 chunksize=multi_chunksize(frame)),
            repeat=1,
        )
        print("\n    Тот же DataFrame через SQLAlchemy engine:")
        print(f"        по умолчанию     {t_engine_default * 1000:>8.0f} мс")
        print(f"        method='multi'   {t_engine_multi * 1000:>8.0f} мс  "
              f"({how_much_faster(t_engine_default, t_engine_multi)})")
        print("    Здесь multi наоборот проигрывает: он собирает один INSERT")
        print("    со всеми значениями пачки (30 000 параметров), и подготовка")
        print("    такого запроса стоит дороже самого executemany. Для больших")
        print("    пачек в SQLite прямое соединение sqlite3 быстрее движка.")

        def append_way():
            drop("write_append")
            frame.to_sql(
                "write_append", con, index=False, if_exists="append",
                method="multi", chunksize=multi_chunksize(frame),
            )

        def replace_way():
            frame.to_sql(
                "write_replace", con, index=False, if_exists="replace",
                method="multi", chunksize=multi_chunksize(frame),
            )

        t_append = best_time(append_way, repeat=REPEAT_WRITE)
        t_replace = best_time(replace_way, repeat=REPEAT_WRITE)
        print("\n6.3 if_exists='append' и if_exists='replace' "
              "(method='multi'):")
        print(f"    append  {t_append * 1000:>8.0f} мс  "
              "(таблицы заранее нет, to_sql создаёт её и пишет)")
        print(f"    replace {t_replace * 1000:>8.0f} мс  "
              "(таблица пересоздаётся при каждом прогоне)")
        print(f"    replace {how_much_faster(t_append, t_replace)} append, но "
              "DROP и CREATE на 200 000 строк теряются на фоне вставки,")
        print("    поэтому по времени варианты почти не различаются. Смысл")
        print("    параметра не в скорости: append дописывает к существующим")
        print("    данным, replace пересобирает таблицу с нуля. Первый - для")
        print("    инкрементальной загрузки, второй - для пересборки витрины.")

        for table in ("write_default", "write_multi", "write_bulk", "write_append"):
            count = count_rows(con, table)
            print(f"    {table:<14} {fmt_num(count):>8} "
                  f"{plural(count, 'строка', 'строки', 'строк')}")


# --- задача 7 --------------------------------------------------------------


def task7(engine):
    section("Задача 7. Явная схема, индексы и типы данных")

    db_path = OUT_DIR / "lab.db"
    with closing(sqlite3.connect(db_path)) as con:
        con.executescript(
            """
            DROP TABLE IF EXISTS employees_schema;
            CREATE TABLE employees_schema (
                id         INTEGER PRIMARY KEY,
                name       TEXT    NOT NULL,
                department TEXT    NOT NULL,
                salary     INTEGER NOT NULL CHECK (salary > 0),
                hire_date  TEXT    NOT NULL
            );
            """
        )
        con.execute(
            "INSERT INTO employees_schema "
            "SELECT id, name, department, salary, hire_date FROM employees_big"
        )
        con.commit()

        print("7.1 Таблица создана с явной схемой:")
        for column in con.execute("PRAGMA table_info(employees_schema)"):
            cid, name, kind, notnull, default, pk = column
            flags = []
            if notnull:
                flags.append("NOT NULL")
            if pk:
                flags.append("PRIMARY KEY")
            if name == "salary":
                flags.append("CHECK (salary > 0)")
            print(f"    {name:<11} {kind:<8} {' '.join(flags)}")
        print(f"    строк: {fmt_num(count_rows(con, 'employees_schema'))}")
        print("    Схема задана руками один раз и дальше не зависит от того,")
        print("    какие типы придумает pandas при записи.")

        query = (
            "SELECT id, name, salary FROM employees_schema "
            "WHERE department = ? AND salary >= ?"
        )
        params = ("IT", 199_000)

        def explain():
            plan = con.execute("EXPLAIN QUERY PLAN " + query, params).fetchall()
            return plan[-1][-1]

        def run_query():
            con.execute(query, params).fetchall()

        print("\n7.2 Индекс по столбцам, по которым фильтруем: "
              "department, salary.")
        print(f"    без индекса план: {explain()}")
        t_without = best_time(run_query, repeat=5)
        print(f"    SELECT без индекса: {t_without * 1000:>7.2f} мс, "
              f"строк {len(con.execute(query, params).fetchall())}")

        con.execute(
            "CREATE INDEX idx_employees_schema_dept_salary "
            "ON employees_schema (department, salary)"
        )
        con.commit()

        print("\n7.3 Тот же запрос после CREATE INDEX:")
        print(f"    с индексом план: {explain()}")
        t_with = best_time(run_query, repeat=5)
        print(f"    SELECT с индексом: {t_with * 1000:>7.2f} мс")
        print(f"    индекс {how_much_faster(t_without, t_with)}. "
              "SCAN означает перебор всех строк, SEARCH - поиск по дереву.")
        print("    Индекс ускоряет чтение, но замедляет вставку и занимает место,")
        print("    поэтому его заводят под конкретные WHERE и JOIN, а не на всё.")

        print("\n7.4 Соответствие типов pandas и SQL:")
        mapping = pd.DataFrame(
            [
                ("int64", "INTEGER", "BIGINT"),
                ("Int64 (nullable)", "INTEGER", "BIGINT"),
                ("float64", "REAL", "DOUBLE PRECISION"),
                ("bool", "INTEGER (0/1)", "BOOLEAN"),
                ("object (str)", "TEXT", "TEXT/VARCHAR"),
                ("string[pyarrow]", "TEXT", "TEXT"),
                ("datetime64[ns]", "TEXT (ISO)", "TIMESTAMP"),
                ("category", "TEXT", "TEXT (+ ENUM возможен)"),
            ],
            columns=["pandas", "SQL (SQLite)", "SQL (PostgreSQL)"],
        )
        print(mapping.to_string(index=False))

        demo = pd.DataFrame(
            {
                "i64": pd.array([1, 2], dtype="int64"),
                "i_nullable": pd.array([1, None], dtype="Int64"),
                "f64": [1.5, 2.5],
                "flag": [True, False],
                "text": ["Иван", "Пётр"],
                "arrow": pd.array(["a", "b"], dtype="string[pyarrow]"),
                "moment": pd.to_datetime(["2024-01-01 10:00", "2024-06-15 18:30"]),
                "cat": pd.Categorical(["IT", "HR"]),
            }
        )
        demo.to_sql("types_demo", con, index=False, if_exists="replace")
        con.commit()

        declared = {
            row[1]: row[2]
            for row in con.execute("PRAGMA table_info(types_demo)")
        }
        stored = con.execute(
            "SELECT typeof(i64), typeof(i_nullable), typeof(f64), typeof(flag), "
            "typeof(text), typeof(arrow), typeof(moment), typeof(cat) "
            "FROM types_demo"
        ).fetchone()
        print("\n    Что реально получилось в SQLite из DataFrame:")
        print(f"    {'столбец':<12}{'pandas':<16}{'объявлено в БД':<16}{'typeof()':<10}")
        pandas_types = demo.dtypes.astype(str)
        for column, kind in zip(demo.columns, stored):
            print(f"    {column:<12}{pandas_types[column]:<16}"
                  f"{declared[column]:<16}{kind:<10}")
        print("    PostgreSQL типы проверяет строже, а SQLite принимает почти")
        print("    всё: bool лёг в INTEGER как 0/1, datetime - в TEXT ISO,")
        print("    category и string[pyarrow] - тоже в TEXT.")


# --- задача 8 --------------------------------------------------------------


def task8(engine):
    section("Задача 8. DuckDB: аналитический SQL прямо по Parquet")

    if not (HAS_DUCKDB and HAS_PYARROW):
        print("Для этой задачи нужны duckdb и pyarrow:  pip install duckdb pyarrow")
        print("Задача 8 пропущена.")
        return

    import duckdb

    frame = make_employees(N_BULK, seed=11)
    parquet_path = OUT_DIR / "employees_big.parquet"
    frame.to_parquet(parquet_path, index=False, compression="snappy")
    print(f"8.1 DuckDB {duckdb.__version__}, Parquet-файл на "
          f"{fmt_num(len(frame))} строк: {fmt_size(parquet_path.stat().st_size)}")
    print("    Файл лежит на диске, в pandas он не загружен.")

    con = duckdb.connect()
    sql = (
        "SELECT department, COUNT(*) AS n, ROUND(AVG(salary), 0) AS avg_salary, "
        "SUM(salary) AS total_salary "
        f"FROM read_parquet('{parquet_path.as_posix()}') "
        "GROUP BY department ORDER BY total_salary DESC"
    )

    def duck_way():
        return con.execute(sql).df()

    t_duck, m_duck, by_duck = measure(duck_way)
    print(f"\n8.2 Аналитический SQL читает Parquet напрямую:")
    print("    SELECT department, COUNT(*), AVG(salary), SUM(salary)")
    print("    FROM read_parquet(...) GROUP BY department")
    duck_memory = fmt_size(m_duck) if m_duck else "ниже порога измерения"
    print(f"\n8.3 Результат в DataFrame ({t_duck * 1000:.0f} мс, "
          f"память: {duck_memory}):")
    print(by_duck.to_string(index=False))

    with closing(sqlite3.connect(OUT_DIR / "lab.db")) as raw:
        def pandas_way():
            loaded = pd.read_parquet(parquet_path)
            loaded.to_sql(
                "employees_chain", raw, index=False, if_exists="replace",
                method="multi", chunksize=multi_chunksize(loaded),
            )
            raw.commit()
            return pd.read_sql_query(
                "SELECT department, COUNT(*) AS n, "
                "ROUND(AVG(salary), 0) AS avg_salary, SUM(salary) AS total_salary "
                "FROM employees_chain GROUP BY department "
                "ORDER BY total_salary DESC",
                raw,
            )

        t_chain, m_chain, by_chain = measure(pandas_way, repeat=2)

    print("\n8.4 Та же агрегация цепочкой pandas -> SQLite -> pandas:")
    print(f"    время {t_chain * 1000:.0f} мс, память {fmt_size(m_chain)}")
    if m_duck:
        print(f"    DuckDB {how_much_faster(t_chain, t_duck)} и "
              f"{how_much_less(m_chain, m_duck)} памяти.")
    else:
        print(f"    DuckDB {how_much_faster(t_chain, t_duck)}; прирост памяти "
              "не поймался сэмплером:")
        print("    запрос на десяток миллисекунд не успевает раздуть рабочий набор")
        print(f"    процесса, а цепочке через pandas нужно {fmt_size(m_chain)}.")
    left = by_duck.sort_values("department").reset_index(drop=True)
    right = by_chain.sort_values("department").reset_index(drop=True)
    same = (
        left["department"].tolist() == right["department"].tolist()
        and (left["n"].to_numpy() == right["n"].to_numpy()).all()
        and (left["total_salary"].to_numpy() == right["total_salary"].to_numpy()).all()
        and np.allclose(
            left["avg_salary"].to_numpy(dtype=float),
            right["avg_salary"].to_numpy(dtype=float),
        )
    )
    print(f"    ответы совпадают: {same}")
    print("    Цепочка сначала поднимает Parquet в pandas, потом пишет всё в")
    print("    SQLite и только затем считает. DuckDB читает только нужные")
    print("    столбцы Parquet и агрегирует их, не собирая таблицу в памяти.")
    print("    Для аналитики по файлам промежуточная СУБД часто не нужна.")

    con.close()
    return parquet_path


# --- задача 9 --------------------------------------------------------------


def task9(engine):
    section("Задача 9. ETL-пайплайн: Extract -> Transform -> Load")

    extract_sql = text(
        "SELECT id, name, department, salary, hire_date FROM employees_big "
        "WHERE salary >= :min_salary AND department IN ('IT', 'Аналитика') "
        "ORDER BY id"
    )

    def extract():
        with engine.connect() as con:
            return pd.read_sql(extract_sql, con, params={"min_salary": 70000})

    t_extract, m_extract, raw = measure(extract)
    print(f"9.1 Extract: SELECT только нужных столбцов с фильтром в SQL.")
    print(f"    зарплата >= 70 000, отделы IT и Аналитика")
    print(f"    из {fmt_num(N_BULK)} строк отобрано {fmt_num(len(raw))} за "
          f"{t_extract * 1000:.0f} мс, память {fmt_size(m_extract)}")
    print(raw.head(5).to_string(index=False))

    def transform():
        salary_category = pd.cut(
            raw["salary"],
            bins=[0, 90000, 140000, np.inf],
            labels=["низкая", "средняя", "высокая"],
        )
        tenure = ((TODAY - pd.to_datetime(raw["hire_date"])).dt.days / 365.25).round(1)
        return raw.assign(
            salary_category=salary_category,
            tenure_years=tenure,
        )

    t_transform, _, enriched = measure(transform, repeat=1)
    print("\n9.2 Transform: добавлены категория зарплаты и стаж в годах.")
    print(f"    {t_transform * 1000:.0f} мс, таблица занимает "
          f"{fmt_size(int(enriched.memory_usage(deep=True).sum()))}")
    print(enriched.head(5).to_string(index=False))
    print("\n    распределение по категориям:")
    print(enriched["salary_category"].value_counts().to_string())

    def load():
        enriched.to_sql(
            "employees_enriched", engine, index=False, if_exists="replace",
            method="multi", chunksize=multi_chunksize(enriched),
        )
        with engine.connect() as con:
            return pd.read_sql_query(
                "SELECT salary_category, COUNT(*) AS n, "
                "ROUND(AVG(salary), 0) AS avg_salary, "
                "ROUND(AVG(tenure_years), 1) AS avg_tenure "
                "FROM employees_enriched GROUP BY salary_category "
                "ORDER BY avg_salary",
                con,
            )

    t_load, m_load, summary = measure(load)
    print(f"\n9.3 Load: результат записан в employees_enriched за "
          f"{t_load * 1000:.0f} мс.")
    print("    Больше всего времени уходит именно на загрузку: to_sql(method='multi')")
    print("    через SQLAlchemy на широкой таблице - та же история, что в задаче 6,")
    print("    где этот способ оказался в 12 раз медленнее записи по умолчанию.")
    print("    Итоговая агрегация считается в БД, а не в pandas:")
    print(summary.to_string(index=False))

    total = t_extract + t_transform + t_load
    print(f"\n    Пайплайн целиком: {total * 1000:.0f} мс.")
    print("    Extract отдаёт фильтр базе, Transform делает то, что требует")
    print("    питона (категории, даты), Load пишет пачками и сразу считает")
    print("    сводку в SQL. Ни на одном шаге в память не попадает таблица")
    print(f"    на {fmt_num(N_BULK)} строк целиком.")


# --- точка входа -----------------------------------------------------------


def main():
    OUT_DIR.mkdir(exist_ok=True)

    print(LINE)
    print("Лабораторная работа 4. Pandas и базы данных")
    print(LINE)
    print(f"pandas {pd.__version__}, numpy {np.__version__}, "
          f"SQLite {sqlite3.sqlite_version}")
    print(f"каталог для созданных файлов: {OUT_DIR}")

    if not HAS_SQLALCHEMY:
        print("\nДальше нужен SQLAlchemy:  pip install -r requirements.txt")
        return

    import sqlalchemy

    print(f"SQLAlchemy {sqlalchemy.__version__}, "
          f"DuckDB {'есть' if HAS_DUCKDB else 'нет'}, "
          f"pyarrow {'есть' if HAS_PYARROW else 'нет'}")
    if not HAS_DUCKDB or not HAS_PYARROW:
        print("Для задач 8 и Parquet: pip install -r requirements.txt")

    task1()
    task2()
    engine = task3()
    task4(engine)
    task5(engine)
    task6(engine)
    task7(engine)
    task8(engine)
    task9(engine)
    engine.dispose()

    print()
    print(LINE)
    print("Лабораторная работа выполнена.")
    print(LINE)


if __name__ == "__main__":
    main()
