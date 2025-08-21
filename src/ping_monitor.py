#!/usr/bin/env python3
import subprocess
import time
import threading
import json
import logging
import os
from datetime import datetime
import math

# File names for config, persistent state, and log
CONFIG_FILE = "config"
STATE_FILE = "state.json"
LOG_FILE = "monitor.log"

# Set up logging (appending to LOG_FILE)
logging.basicConfig(filename=LOG_FILE, level=logging.INFO,
                    format='%(asctime)s %(message)s', datefmt='%Y-%m-%d %H:%M:%S')

# Global persistent state to survive restarts (per IP)
STATE_LOCK = threading.Lock()
state = {}

def load_config():
    """Load configuration from CONFIG_FILE.
       Format per line: IP,interval in seconds
    """
    config = []
    if not os.path.exists(CONFIG_FILE):
        logging.error(f"Config file {CONFIG_FILE} not found.")
        return config
    with open(CONFIG_FILE, 'r') as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split(',')
            if len(parts) >= 2:
                ip = parts[0].strip()
                try:
                    interval = float(parts[1].strip())
                except ValueError:
                    interval = 10  # default interval if parsing fails
                config.append((ip, interval))
    return config

def load_state():
    """Load persistent state from STATE_FILE."""
    global state
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, 'r') as f:
                state = json.load(f)
        except Exception as e:
            logging.error("Error loading state file: " + str(e))
            state = {}
    else:
        state = {}

def save_state():
    """Save current state to STATE_FILE."""
    with STATE_LOCK:
        try:
            with open(STATE_FILE, 'w') as f:
                json.dump(state, f, indent=4)
        except Exception as e:
            logging.error("Error saving state file: " + str(e))

def ping_ip(ip):
    """Ping an IP address once.
       Returns (success_flag, response_time (ms) if available, raw output)
    """
    try:
        result = subprocess.run(["ping", "-c", "1", "-W", "2", ip],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        if result.returncode == 0:
            output = result.stdout
            response_time = None
            for token in output.split():
                if token.startswith("time="):
                    try:
                        # Remove the "ms" if present
                        response_time = float(token.split('=')[1].replace("ms", ""))
                    except Exception:
                        response_time = None
                    break
            return True, response_time, output.strip()
        else:
            return False, None, result.stderr.strip()
    except Exception as e:
        return False, None, str(e)

def compute_stats(times):
    """Compute mean and standard deviation for a list of numerical times."""
    n = len(times)
    if n == 0:
        return None, None
    mean = sum(times) / n
    variance = sum((x - mean) ** 2 for x in times) / n
    std = math.sqrt(variance)
    return mean, std

def monitor_ip(ip, interval):
    """
    State machine for monitoring:
      States: "unknown", "up", "down"
      When transitioning to "up": record first up ping.
      While "up": accumulate ping times.
      When transitioning to "down": record last up ping and compute summary.
      When "down": count pings and measure duration.
      On recovery, record first up after down.
    """
    global state
    with STATE_LOCK:
        if ip not in state:
            # Initialize state per IP
            state[ip] = {
                "state": "unknown",  # current state
                "up": {},            # info for the current up period
                "down": {}           # info for the current down period
            }
    while True:
        current_time = datetime.now().isoformat(timespec='seconds')
        success, resp_time, output = ping_ip(ip)
        with STATE_LOCK:
            ip_state = state[ip]
            current_state = ip_state["state"]

            if success:
                # We have a successful ping.
                if current_state in ["unknown", "down"]:
                    # Transition from down/unknown to up.
                    # If coming from down, log the down period summary.
                    if current_state == "down" and ip_state.get("down"):
                        down_info = ip_state["down"]
                        down_duration = (datetime.fromisoformat(current_time) -
                                         datetime.fromisoformat(down_info["start_time"])).total_seconds()
                        logging.info(f"{ip} DOWN period: started at {down_info['start_time']}, "
                                     f"first failed ping: {down_info.get('first_down')}, "
                                     f"count: {down_info.get('count', 1)}, duration: {down_duration:.2f} seconds")
                        # Clear down state.
                        ip_state["down"] = {}
                    # Start a new up period.
                    ip_state["state"] = "up"
                    ip_state["up"] = {
                        "start_time": current_time,
                        "first_up": {"timestamp": current_time, "response_time": resp_time, "output": output},
                        "last_up": {"timestamp": current_time, "response_time": resp_time, "output": output},
                        "times": [resp_time] if resp_time is not None else []
                    }
                    logging.info(f"{ip} transitioned UP: first up {ip_state['up']['first_up']}")
                elif current_state == "up":
                    # Continuation of up state.
                    # Update last up and add to stats.
                    up_info = ip_state["up"]
                    up_info["last_up"] = {"timestamp": current_time, "response_time": resp_time, "output": output}
                    if resp_time is not None:
                        up_info["times"].append(resp_time)
                    # (No log here for continuous up.)
                # Set state back.
                state[ip] = ip_state
            else:
                # Ping failed.
                if current_state in ["unknown", "up"]:
                    # Transition from up/unknown to down.
                    if current_state == "up":
                        # Before switching, compute stats for the up period.
                        up_info = ip_state["up"]
                        mean, std = compute_stats(up_info["times"])
                        logging.info(f"{ip} UP period summary: started at {up_info['start_time']}, "
                                     f"first up: {up_info['first_up']}, last up: {up_info['last_up']}, "
                                     f"mean: {mean:.2f} ms, std: {std:.2f} ms, count: {len(up_info['times'])}")
                        # Also record this as a boundary: the last successful ping before drop.
                    # Now start down period.
                    ip_state["state"] = "down"
                    # If not already started, record the first down.
                    if not ip_state.get("down") or not ip_state["down"].get("start_time"):
                        ip_state["down"] = {
                            "start_time": current_time,
                            "first_down": {"timestamp": current_time, "output": output},
                            "count": 1
                        }
                        logging.info(f"{ip} transitioned DOWN: first down {ip_state['down']['first_down']}")
                    else:
                        # Already in down state: update count.
                        ip_state["down"]["count"] += 1
                elif current_state == "down":
                    # Continuation of down state.
                    ip_state["down"]["count"] += 1
                    # (No extra logging for continuous down.)
                state[ip] = ip_state
        save_state()
        time.sleep(interval)

def main():
    load_state()
    config = load_config()
    if not config:
        logging.error("No valid configuration found. Exiting.")
        return
    threads = []
    for ip, interval in config:
        t = threading.Thread(target=monitor_ip, args=(ip, interval), daemon=True)
        t.start()
        threads.append(t)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Shutting down ping monitor.")

if __name__ == "__main__":
    main()
