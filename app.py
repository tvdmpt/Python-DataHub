"""
Демонстрационное приложение: работа с числами, многопроцессность,
гонка данных, взаимоблокировка и логирование.
Всё в одном файле, без сторонних библиотек.
"""

import json
import os
import time
import threading
import multiprocessing
from datetime import datetime


# ---------- Логирование ----------

class Logger:
    """Простой логгер: пишет сообщения в файл с временной меткой."""

    def __init__(self, path):
        self.path = path

    def write(self, msg):
        stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{stamp}] {msg}"
        # дописываем в файл, менеджер контекста сам закроет его
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(msg)  # заодно показываем пользователю


# ---------- Источники данных (наследование + полиморфизм) ----------

class DataSource:
    """Базовый класс. Наследники сами решают, откуда брать числа."""

    def load(self):
        raise NotImplementedError


class DefaultSource(DataSource):
    """Если файла нет — берём числа от 1 до 1000."""

    def load(self):
        return list(range(1, 1001))


class JsonSource(DataSource):
    """Читаем список чисел из JSON. Если что-то не так — кидаем наверх."""

    def __init__(self, path):
        self.path = path

    def load(self):
        with open(self.path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, list):
            raise ValueError("В файле ожидался список чисел")
        return data


def get_numbers(path, log):
    """
    Пытаемся прочитать JSON. Если файла нет или он битый —
    создаём числа по умолчанию и сразу сохраняем их.
    """
    source = JsonSource(path)
    try:
        numbers = source.load()
        log.write(f"Прочитано {len(numbers)} чисел из {path}")
    except (FileNotFoundError, ValueError, json.JSONDecodeError) as e:
        log.write(f"Не удалось прочитать файл ({e}). Создаю числа 1..1000")
        numbers = DefaultSource().load()
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(numbers, f)
            log.write(f"Числа по умолчанию сохранены в {path}")
        except OSError as e:
            log.write(f"Не смог сохранить файл: {e}")
    return numbers


# ---------- Вычисления ----------

def chunk_sum(chunk):
    """Сумма одного куска — выполняется в отдельном процессе."""
    return sum(chunk)


def calc_single(numbers):
    """Однопроцессный подсчёт суммы и среднего."""
    total = sum(numbers)
    return total, total / len(numbers)


def calc_pool(numbers, workers=4):
    """То же самое, но сумму считаем параллельно через пул процессов."""
    size = len(numbers) // workers
    chunks = [numbers[i:i + size] for i in range(0, len(numbers), size)]
    with multiprocessing.Pool(workers) as pool:
        partials = pool.map(chunk_sum, chunks)
    total = sum(partials)
    return total, total / len(numbers)


# ---------- Гонка данных и её исправление ----------

class Counter:
    """Счётчик с двумя режимами инкремента: небезопасным и с блокировкой."""

    def __init__(self):
        self.value = 0
        self.lock = threading.Lock()

    def unsafe_inc(self, times):
        for _ in range(times):
            tmp = self.value      # читаем
            time.sleep(0)         # отдаём управление — тут вклинивается другой поток
            self.value = tmp + 1  # пишем по старому значению, обновления теряются

    def safe_inc(self, times):
        for _ in range(times):
            with self.lock:       # блокировка снимает гонку
                self.value += 1


def run_counter(method, per_thread=2000, threads_n=10):
    """Запускаем 10 потоков, каждый инкрементит счётчик."""
    counter = Counter()
    target = getattr(counter, method)
    threads = [threading.Thread(target=target, args=(per_thread,))
               for _ in range(threads_n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return counter.value, per_thread * threads_n


# ---------- Взаимоблокировка (deadlock) ----------

def deadlock_demo(log):
    """
    Два потока берут две блокировки в разном порядке — классический deadlock.
    Ставим таймаут, чтобы программа не зависла навсегда.
    """
    lock_a = threading.Lock()
    lock_b = threading.Lock()
    stuck = []

    def worker1():
        lock_a.acquire()
        time.sleep(0.1)
        # пробуем взять B, но второй поток уже держит её
        if not lock_b.acquire(timeout=1):
            stuck.append("поток 1 не дождался B")
        else:
            lock_b.release()
        lock_a.release()

    def worker2():
        lock_b.acquire()
        time.sleep(0.1)
        if not lock_a.acquire(timeout=1):
            stuck.append("поток 2 не дождался A")
        else:
            lock_a.release()
        lock_b.release()

    t1 = threading.Thread(target=worker1)
    t2 = threading.Thread(target=worker2)
    t1.start(); t2.start()
    t1.join(); t2.join()

    if stuck:
        log.write("Взаимоблокировка поймана: " + "; ".join(stuck))
    else:
        log.write("Взаимоблокировки не случилось (повезло с планировщиком)")


def deadlock_fixed(log):
    """
    Лечится просто: оба потока всегда берут блокировки в одном порядке.
    Тогда зависнуть невозможно.
    """
    lock_a = threading.Lock()
    lock_b = threading.Lock()
    done = []

    def worker(name):
        # порядок одинаковый для всех: сначала A, потом B
        with lock_a:
            time.sleep(0.05)
            with lock_b:
                done.append(name)

    t1 = threading.Thread(target=worker, args=("поток 1",))
    t2 = threading.Thread(target=worker, args=("поток 2",))
    t1.start(); t2.start()
    t1.join(); t2.join()

    log.write(f"Без взаимоблокировки оба отработали: {', '.join(done)}")


# ---------- Главная программа ----------

def main():
    log = Logger("app.log")
    log.write("=== Запуск приложения ===")

    # 1. Читаем числа
    numbers = get_numbers("numbers.json", log)

    # 2. Раздуваем массив до 10 млн элементов
    target = 10_000_000
    numbers = (numbers * (target // len(numbers) + 1))[:target]
    log.write(f"Массив увеличен до {len(numbers):,} элементов")

    # 3. Считаем двумя способами и сравниваем время
    t0 = time.perf_counter()
    s1, avg1 = calc_single(numbers)
    t_single = time.perf_counter() - t0
    log.write(f"Однопроцессно: сумма={s1:,}, среднее={avg1:.2f}, "
              f"время={t_single:.3f} с")

    t0 = time.perf_counter()
    s2, avg2 = calc_pool(numbers)
    t_pool = time.perf_counter() - t0
    log.write(f"Через Pool:     сумма={s2:,}, среднее={avg2:.2f}, "
              f"время={t_pool:.3f} с")

    faster = "Pool" if t_pool < t_single else "однопроцессный способ"
    log.write(f"Быстрее оказался: {faster}")
    log.write("(для простого sum накладные расходы Pool обычно перевешивают "
              "выигрыш — параллелизм выгоден на тяжёлых вычислениях)")

    # 4. Гонка данных
    log.write("--- Демонстрация гонки данных ---")
    got, expected = run_counter("unsafe_inc")
    log.write(f"Без блокировки: получили {got:,}, ожидали {expected:,} "
              f"(потеряно {expected - got:,})")
    got, expected = run_counter("safe_inc")
    log.write(f"С блокировкой:  получили {got:,}, ожидали {expected:,} "
              f"({'верно' if got == expected else 'ошибка'})")

    # 5. Взаимоблокировка
    log.write("--- Демонстрация взаимоблокировки ---")
    deadlock_demo(log)
    deadlock_fixed(log)

    log.write("=== Готово ===")


# защита от запуска при импорте + нужна для multiprocessing на Windows
if __name__ == "__main__":
    main()
