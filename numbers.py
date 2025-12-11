import multiprocessing as mp
import threading
import time
import os

TOTAL_NUMBERS = 100_000_000
BATCH = 10_000_000
SUB_BATCH = 100_000
OUTPUT_DIR = "final_parts"
BUFFER_SIZE = 10 * 1024 * 1024  # 10 Mo


def generate_segment(start, end, output_file, counter, lock):
    """Génère une plage de nombres et met à jour le compteur partagé via Manager."""
    buffer = []
    with open(output_file, "w", buffering=BUFFER_SIZE) as f:
        for i in range(start, end):
            buffer.append(f"{i:08d}\n")
            if len(buffer) >= SUB_BATCH:
                f.write("".join(buffer))
                with lock:
                    counter.value += len(buffer)
                buffer.clear()

        # flush final
        if buffer:
            f.write("".join(buffer))
            with lock:
                counter.value += len(buffer)


def monitor_progress(counter, total, start_time, interval=5):
    """Affiche l’état toutes les `interval` secondes avec vitesse et ETA."""
    while counter.value < total:
        time.sleep(interval)
        progress = counter.value
        percent = (progress / total) * 100
        elapsed = time.time() - start_time
        speed = progress / elapsed if elapsed > 0 else 0
        remaining = (total - progress) / speed if speed > 0 else 0
        print(f"[STATUS] {progress:,}/{total:,} lignes ({percent:.2f}%), "
              f"{speed:,.0f} lignes/s, ETA: {int(remaining)}s")
    # état final
    elapsed = time.time() - start_time
    print(f"[STATUS] Terminé : {counter.value:,}/{total:,} lignes en {int(elapsed)}s "
          f"({counter.value/elapsed:,.0f} lignes/s)")


def main():
    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)

    num_processes = mp.cpu_count()

    # Création du manager et objets partagés
    manager = mp.Manager()
    counter = manager.Value('i', 0)
    lock = manager.Lock()

    start_time = time.time()

    # Lancement du thread de monitoring
    monitor_thread = threading.Thread(target=monitor_progress, args=(counter, TOTAL_NUMBERS, start_time))
    monitor_thread.start()

    # Préparation des tâches
    tasks = []
    for idx in range(num_processes):
        start = idx * (TOTAL_NUMBERS // num_processes)
        end = (idx + 1) * (TOTAL_NUMBERS // num_processes) if idx < num_processes - 1 else TOTAL_NUMBERS
        output_file = os.path.join(OUTPUT_DIR, f"segment_{idx:02d}.txt")
        tasks.append((start, end, output_file, counter, lock))

    # Pool multiprocessing
    with mp.Pool(processes=num_processes) as pool:
        pool.starmap(generate_segment, tasks)

    monitor_thread.join()
    print("Tous les fichiers finaux sont générés.")


if __name__ == "__main__":
    main()
