# utils.py
import time

def add_log(logs_list, agent_name, message):
    ligne = f"[{time.strftime('%H:%M:%S')}] {agent_name} : {message}"
    logs_list.insert(0, ligne)
    if len(logs_list) > 20:
        logs_list.pop()