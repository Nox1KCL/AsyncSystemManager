import asyncio
import aiohttp

import logging
from rich.logging import RichHandler
import psutil


# region Logger
shell_format = "%(message)s"
file_format = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
formatter = logging.Formatter(file_format)


class InfoOnlyFilter(logging.Filter):
    """Filter that only allows INFO level messages (excludes WARNING, ERROR, CRITICAL)"""
    def filter(self, record):
        return record.levelno == logging.INFO


all_logs_handler = logging.FileHandler("responses.log", encoding="utf-8")
all_logs_handler.setLevel(logging.INFO)
all_logs_handler.setFormatter(formatter)
all_logs_handler.addFilter(InfoOnlyFilter())

error_logs_handler = logging.FileHandler("errors.log", encoding="utf-8")
error_logs_handler.setLevel(logging.ERROR)
error_logs_handler.setFormatter(formatter)

system_logs_handler = logging.FileHandler("system_info.log", encoding="utf-8")
system_logs_handler.setLevel(logging.INFO)
system_logs_handler.setFormatter(formatter)

shell_handler = RichHandler(rich_tracebacks=True, markup=True)
shell_handler.setLevel(logging.INFO)
shell_handler.setFormatter(logging.Formatter(shell_format))

logging.basicConfig(
    level="INFO",
    handlers=[shell_handler, all_logs_handler, error_logs_handler]
)

system_logger = logging.getLogger("system")
system_logger.addHandler(system_logs_handler)
system_logger.propagate = False
# endregion


def save_to_log_file(log_message, state):
    match state:
        case 'info':
            logging.info(log_message)
        case 'error':
            logging.error(log_message)
        case 'system':
            system_logger.info(log_message)
        case _:
            logging.exception("Undefined state |" + log_message) 


async def worker(name, queue, limit_for_workers, stop_event):
    while not stop_event.is_set():
        try:

            data = await queue.get()

            if  isinstance(data, tuple):
                log_message, state = data
            else:
                log_message, state = data, 'info'

            async with limit_for_workers:
                await asyncio.to_thread(save_to_log_file, log_message, state)
            

            queue.task_done()

        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"Worker {name} | Exception {e}")
            

async def check_connection(url, queue, session):
    try:

        async with session.get(url) as response:
            await queue.put(f'Status for {url}: {response.status}')
            print(f'Connection with.. {url}')

    except aiohttp.ClientConnectorError as e:
        await queue.put((f'Error with {url} | {e}', 'error'))
    except asyncio.TimeoutError as e:
        await queue.put((f'Error with {url} | {e}', 'error'))


def resources_monitoring():
    cpu_usage = psutil.cpu_percent(interval=1)
    memory_info = psutil.virtual_memory()
    return f'CPU Usage: {cpu_usage}% | Used memory: {memory_info.used / (1024**3):.2f} GB'


async def safe_check(url, queue, session, timeout):
    try:
        await asyncio.wait_for(check_connection(url, queue, session), timeout=timeout)
    except asyncio.TimeoutError:
        await queue.put((f"Timeout for {url}", 'error'))


async def main():
    log_queue = asyncio.Queue()
    limit_for_workers = asyncio.Semaphore(3)
    stop_event = asyncio.Event()

    sites = [
        "https://google.com", 
        "https://github.com", 
        "https://python.org",
        "https://stackoverflow.com", 
        "https://wikipedia.org", 
        "https://not-exists-site.com",
        "https://reddit.com", 
        "https://amazon.com", 
        "https://netflix.com"
    ]

    try:        
        async with aiohttp.ClientSession() as session:
            try:
                async with asyncio.TaskGroup() as tg:

                    for i in range(1, 4):
                        tg.create_task(worker(f'W-{i}', log_queue, limit_for_workers, stop_event))
                        
                    while True:
                        for url in sites:
                            tg.create_task(safe_check(url, log_queue, session, 2))
                            
                        resources = await asyncio.to_thread(resources_monitoring)
                        await log_queue.put((resources, 'system'))

                        await asyncio.sleep(4)

            except ExceptionGroup as eg:
                print(f"Групова помилка: {eg}")

    except (asyncio.CancelledError, KeyboardInterrupt):
        print("Stop signal")
    finally:        
        print("Очікування обробки залишків у черзі...")
        try:
            await asyncio.wait_for(log_queue.join(), timeout=5.0)
        except asyncio.TimeoutError:
            print("Не всі логи встигли записатися (тайм-аут)")

        current_task = asyncio.current_task()
        tasks = [t for t in asyncio.all_tasks() if t is not current_task]
        
        for task in tasks:
            task.cancel()
        
        await asyncio.gather(*tasks, return_exceptions=True)
        print("✅ Всі ресурси звільнено. До побачення!")


if __name__ == "__main__":
    asyncio.run(main())
