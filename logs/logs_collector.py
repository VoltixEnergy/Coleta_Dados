import subprocess
import getmac

def get_containers_name():
  docker_ps_query = None
  docker_ps_query2 = None

  try:
    docker_ps_query = subprocess.check_output(
        "docker ps -a",
        shell=True
    ).decode("utf-8")

    docker_ps_query2 = subprocess.check_output(
          "docker ps",
          shell=True
      ).decode("utf-8")
  except:
    print("Erro ao executar: docker ps -a")
    return []

  containers_info = docker_ps_query.split("\n")
  containers_info = containers_info[1 : len(containers_info) -1]

  active_containers = len(docker_ps_query2.split("\n")) -2

  container_names = []
  for info in containers_info:
    info_splited = info.split(" ")
    container_name = info_splited[len(info_splited) -1]
    container_names.append(container_name)

  return container_names, active_containers

def get_container_logs(names: list, since: str, until: str):
  container_logs = {}
  
  try:
    for name in names:
      query = subprocess.check_output(
          f"docker logs --since {since} --until {until} {name}",
          shell=True
      ).decode("utf-8")
      query_splited = query.split("\n")
      log_lines = query_splited[1 : len(query_splited) -1]

      container_logs[name] = log_lines
  except:
    print("Erro ao executar: docker logs --since...")

  return container_logs

def transform_logs_to_csv_text(logs: dict, all_containers, active_containers):
  all_containers = str(all_containers)
  active_containers = str(active_containers)
  csv_output = "mac_address;containers_count;active_containers_count;container_name;level;ts;scope;message;stacktrace\n"

  mac_address = (
    getmac.get_mac_address()
    or "Desconhecido"
  )

  for container_name, logs in logs.items():
    for log in logs:
      log_splited = None
      try:
        log_splited = log.split(" | ")
      except:
        pass

      if log_splited[0] in ["INFO", "WARN"]:
        csv_output += "\n"
        log_level = log_splited[0] + ";"
        log_timestamp = log_splited[1] + ";"
        log_scope = log_splited[2] + ";"
        log_message = log_splited[3] + ";"
        csv_output += mac_address + ";" + all_containers + ";" + active_containers + ";" + container_name + ";" + log_level + log_timestamp + log_scope + log_message
        continue
      if log_splited[0] == "ERROR":
        csv_output += "\n"
        log_level = log_splited[0] + ";"
        log_timestamp = log_splited[1] + ";"
        log_scope = log_splited[2] + ";"
        log_message = log_splited[3] + ";"
        csv_output += mac_address + ";" + all_containers + ";" + active_containers + ";" + container_name + ";" + log_level + log_timestamp + log_scope + log_message
        continue
      
      csv_output += log
      
    csv_output += "\n"
  return csv_output

def main(since: str, until: str):
  containers_name, active_containers = get_containers_name()
  logs = get_container_logs(containers_name, since, until)
  csv_text = transform_logs_to_csv_text(logs, len(containers_name), active_containers)

  return csv_text