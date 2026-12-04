"""Break things while the load runs.

Each round picks one fault:
  kill_replica   SIGKILL the uvicorn process inside a replica (a real `kill -9`);
                 Docker restarts it, nginx routes around it meanwhile
  pause_payments freeze the payment provider, so charges time out mid-flight

    uv run python -m harness.chaos --duration 60 --every 6
"""

import argparse
import asyncio
import random
import subprocess
import time

REPLICAS = ("inventory-app1-1", "inventory-app2-1")
PAYMENTS = "inventory-payments-1"


def docker(*args: str) -> str:
    done = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    return (done.stdout or done.stderr).strip()


def log(message: str) -> None:
    print(f"[chaos {time.strftime('%H:%M:%S')}] {message}", flush=True)


async def kill_replica(rng: random.Random) -> None:
    target = rng.choice(REPLICAS)
    docker("exec", target, "sh", "-c", "kill -9 $(pgrep -f uvicorn)")
    log(f"kill -9 uvicorn in {target}")


async def pause_payments(rng: random.Random) -> None:
    seconds = rng.uniform(2, 5)
    docker("pause", PAYMENTS)
    log(f"paused payments for {seconds:.1f}s")
    await asyncio.sleep(seconds)
    docker("unpause", PAYMENTS)


async def main(args: argparse.Namespace) -> None:
    rng = random.Random(args.seed)
    faults = [kill_replica, kill_replica, pause_payments]
    deadline = time.monotonic() + args.duration
    await asyncio.sleep(args.warmup)
    while time.monotonic() < deadline:
        await rng.choice(faults)(rng)
        await asyncio.sleep(args.every)
    docker("unpause", PAYMENTS)  # never leave it frozen
    log("done")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=60)
    parser.add_argument("--every", type=float, default=6)
    parser.add_argument("--warmup", type=float, default=2)
    parser.add_argument("--seed", type=int, default=3)
    asyncio.run(main(parser.parse_args()))
