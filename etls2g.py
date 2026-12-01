import os
import io
import json
import unicodedata
import pandas as pd
import boto3
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv
import mysql.connector




# ==============================================================================
# 0. CONFIGURAÇÕES
# ==============================================================================

load_dotenv()
BUCKET_SILVER = os.getenv("S3_BUCKET_SILVER")
BUCKET_GOLD = os.getenv("S3_BUCKET_GOLD")

PREFIXO_SILVER = "silver/detalhado/"   # de onde lemos
PASTA_GOLD = "gold/"                   # dashboard de cada empresa -> gold/<id_da_empresa>.json
PASTA_ALERTAS = "alerts/"              # alertas de cada empresa  -> alerts/<id_da_empresa>.json
PASTA_NOC = "noc/"                     # dash NOC específica      -> noc/<id_da_empresa>.json

FUSO_COLETA = "America/Sao_Paulo"

JANELA_HORAS = 1          # quanto tempo para trás o gráfico mostra
BUCKET_MINUTOS = 5        # cada ponto do gráfico resume 5 minutos
JANELA_NOC_MINUTOS = 5    # quanto tempo para trás o gráfico principal da dash NOC mostra
BUCKET_NOC_SEGUNDOS = 30  # cada ponto do gráfico da NOC resume 30 s (use 300 para pontos de 5 min)
MAX_ARQUIVOS_SILVER = 200 # lê no máximo os 200 arquivos mais recentes do Silver

ALERTA_ABAIXO_MINIMO = -1   # valor abaixo do mínimo cadastrado
ALERTA_PROXIMO_MAXIMO = 0   # valor já chegou a 75% do máximo (sem ultrapassá-lo)
ALERTA_ACIMA_MAXIMO = 1     # valor acima do máximo cadastrado
PROXIMO_MAXIMO_PCT = 0.75   # a partir de quanto do máximo vira "próximo do máximo"

# Métricas que têm mínimo e máximo no banco:
#   coluna do CSV: (nome exibido, unidade, mínimo padrão, máximo padrão)
# Os padrões só valem para um MAC que não está no banco.
METRICAS = {
    "cpu_use_percent":    ("CPU", "%", 0, 100),
    "ram_use_percent":    ("RAM", "%", 0, 100),
    "disk_use_percent":   ("Disco", "%", 0, 100),
    "network_sent":       ("Rede enviada", "MB", 0, 1000),
    "network_received":   ("Rede recebida", "MB", 0, 1000),
    "package_drop_total": ("Pacotes perdidos", "un", 0, 100),
}


def normalizar_nome(texto):
    """'Rede enviada' -> 'rede_enviada' (sem acento, minúsculo, espaço vira _)."""
    texto = unicodedata.normalize("NFKD", str(texto)).encode("ascii", "ignore").decode()
    return texto.strip().lower().replace(" ", "_").replace("-", "_")


# Aceita, no banco (especificacao.nome), tanto o nome da coluna do CSV
# ("cpu_use_percent") quanto o nome exibido ("CPU", "Rede enviada"...).
MAPA_METRICAS = {}
for _coluna, (_nome, _, _, _) in METRICAS.items():
    MAPA_METRICAS[normalizar_nome(_coluna)] = _coluna
    MAPA_METRICAS[normalizar_nome(_nome)] = _coluna

# Preenchido na execução com o mínimo e o máximo de cada métrica, lidos do banco:

LIMITES = {}

# Preenchido na execução: a empresa dona de cada servidor.


EMPRESAS = {}


# ==============================================================================
# 1. FUNÇÕES AUXILIARES
# ==============================================================================
def meio_termo(serie):
    """
    Ponto médio entre a MÉDIA e a MEDIANA.
    A média sofre com picos isolados; a mediana ignora o comportamento extremo.
    O meio-termo entre as duas é mais estável e mais fiel ao que o usuário vê.
    """
    return (serie.mean() + serie.median()) / 2


def meio_termo_por_grupo(df, chaves, colunas):
    """Mesma ideia do meio_termo, mas calculada para cada grupo (cada servidor)."""
    grupos = df.groupby(chaves)[colunas]
    return (grupos.mean() + grupos.median()) / 2


def decimal(valor):
    """Número com até 2 casas (para MB). Valor vazio (NaN) vira 0."""
    return 0 if pd.isna(valor) else round(float(valor), 2)


def inteiro(valor):
    """Arredonda para inteiro. Valor vazio (NaN) vira 0."""
    return 0 if pd.isna(valor) else int(round(float(valor)))


def numero(valor):
    """Número para texto, no formato brasileiro: 95,3 e 80."""
    texto = f"{float(valor):.1f}"
    if texto.endswith(".0"):
        texto = texto[:-2]
    return texto.replace(".", ",")


def iso_utc(timestamp):
    """Formata como 2026-10-10T15:00:00Z."""
    return timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")


def nome_servidor(mac_address):
    """Nome mostrado no dashboard: o próprio MAC, que é o que identifica o servidor."""
    return str(mac_address)


# ==============================================================================
# 2. EXTRACT
# ==============================================================================
def carregar_silver(s3_client):
    """Lê os CSVs detalhados mais recentes da pasta 'silver/detalhado/'."""
    print(f"[EXTRACT] Listando '{PREFIXO_SILVER}' no bucket '{BUCKET_SILVER}'...")

    arquivos = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET_SILVER, Prefix=PREFIXO_SILVER):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                arquivos.append(obj)

    if not arquivos:
        print("[Aviso] Nenhum CSV encontrado no Silver.")
        return pd.DataFrame()

    # Os mais recentes primeiro; ficamos só com os últimos N para não crescer sem limite
    arquivos.sort(key=lambda obj: obj["LastModified"], reverse=True)
    arquivos = arquivos[:MAX_ARQUIVOS_SILVER]

    lista_dfs = []
    for obj in arquivos:
        resposta = s3_client.get_object(Bucket=BUCKET_SILVER, Key=obj["Key"])
        # Tudo como texto aqui: a conversão para número (com vírgula ou ponto
        # decimal) é feita em preparar_dados, de forma controlada.
        lista_dfs.append(
            pd.read_csv(io.BytesIO(resposta["Body"].read()), sep=";", dtype=str)
        )

    df = pd.concat(lista_dfs, ignore_index=True)
    print(f"[EXTRACT] {len(arquivos)} arquivo(s) lido(s), {len(df)} registros.")
    print(f"[DEBUG] Colunas do Silver: {list(df.columns)}")
    print(f"[DEBUG] Amostra do Silver:\n{df.head(3).to_string()}")
    return df


def conectar_banco():
    """Conecta no MySQL com as variáveis de ambiente: DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_DATABASE."""
    return mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE", "voltix"),
        connection_timeout=10,
    )


def formatar_mac(mac):
    """E0D55DAA58E3 -> E0:D5:5D:AA:58:E3 (o mesmo formato que as Lambdas usam)."""
    if isinstance(mac, (bytes, bytearray)):
        mac = mac.decode()
    mac = str(mac).replace(":", "").replace("-", "").upper()
    return ":".join(mac[i:i + 2] for i in range(0, len(mac), 2))


def carregar_limites():
    """
    Lê direto do banco MySQL:
      - a empresa dona de cada servidor (tabela instancia);
      - o mínimo e o máximo de cada métrica de cada servidor (tabela metrica).
    Devolve (limites, empresas):
      limites  = {mac: {metrica: {metrica_id, minimo, maximo, unidade}}}
      empresas = {mac: id_da_empresa}
    """
    print(f"[BANCO] Conectando em '{os.getenv('DB_HOST')}' (banco '{os.getenv('DB_DATABASE', 'voltix')}')...")
    conexao = conectar_banco()
    try:
        cursor = conexao.cursor()

        cursor.execute("SELECT endereco_mac, empresa_id FROM instancia WHERE deletado_em IS NULL")
        empresas = {formatar_mac(mac): str(empresa_id) for mac, empresa_id in cursor.fetchall()}

        cursor.execute("""
            SELECT i.endereco_mac, m.id, e.nome, m.minimo, m.maximo, m.unidade_medida
            FROM metrica m
            JOIN especificacao e ON e.id = m.especificacao_id
            JOIN instancia i ON i.id = m.instancia_id
            WHERE m.deletado_em IS NULL
              AND i.deletado_em IS NULL
        """)
        linhas = cursor.fetchall()
    finally:
        conexao.close()

    limites = {}
    nomes_desconhecidos = set()
    for mac, metrica_id, nome_banco, minimo, maximo, unidade in linhas:
        # Traduz o nome da especificação do banco para a coluna do CSV
        metrica = MAPA_METRICAS.get(normalizar_nome(nome_banco))
        if metrica is None:
            nomes_desconhecidos.add(str(nome_banco))
            continue

        dados = {"metrica_id": str(metrica_id), "unidade": unidade}
        if minimo is not None:   # mínimo/máximo vazio no banco: vale o padrão da tabela METRICAS
            dados["minimo"] = float(minimo)
        if maximo is not None:
            dados["maximo"] = float(maximo)
        limites.setdefault(formatar_mac(mac), {})[metrica] = dados

    if nomes_desconhecidos:
        print(f"[Aviso] Nomes de especificação no banco sem correspondência nas METRICAS: {sorted(nomes_desconhecidos)}")

    print(f"[BANCO] {len(empresas)} servidor(es) e {len(limites)} com métricas cadastradas.")
    return limites, empresas


# ==============================================================================
# 3. TRANSFORM
# ==============================================================================
COLUNAS_OBRIGATORIAS = [
    "mac_address", "created_at",
    "cpu_use_percent", "ram_use_percent", "disk_use_percent",
    "network_sent", "network_received", "package_drop_total",
]


def metricas_disponiveis(df):
    """Colunas numéricas usadas nos cálculos."""
    return [c for c in COLUNAS_OBRIGATORIAS if c not in ("mac_address", "created_at")]


def para_numero(serie):
    """
    Converte uma coluna de texto em número, aceitando vírgula decimal ("45,3")
    e ponto decimal ("45.3"). Se vier no formato "1.234,5", o ponto é tratado
    como separador de milhar.
    """
    if pd.api.types.is_numeric_dtype(serie):
        return serie

    texto = serie.astype(str).str.strip()
    tem_virgula = texto.str.contains(",", regex=False)
    # Onde há vírgula, o ponto é milhar: remove o ponto e troca a vírgula por ponto
    texto = texto.where(~tem_virgula, texto.str.replace(".", "", regex=False).str.replace(",", ".", regex=False))
    return pd.to_numeric(texto, errors="coerce")


def preparar_dados(df):
    """Confere as colunas, converte tipos e ajusta o fuso."""
    faltando = [c for c in COLUNAS_OBRIGATORIAS if c not in df.columns]
    if faltando:
        raise ValueError(f"Colunas ausentes no Silver: {faltando}")

    df = df.copy()
    total_inicial = len(df)

    # O Silver grava a data como dia/mês/ano ("01/12/2026 12:10:05"). Sem dayfirst,
    # o pandas lê 01/12 como 12 de janeiro. Datas ISO (2026-12-01 ...) continuam válidas.
    df["created_at"] = pd.to_datetime(df["created_at"], dayfirst=True, errors="coerce")
    df = df.dropna(subset=["mac_address", "created_at"])
    if len(df) < total_inicial:
        print(f"[Aviso] {total_inicial - len(df)} linha(s) descartada(s) por MAC ou data inválidos.")

    # O MAC identifica o servidor: padroniza (maiúsculas e ":" como separador)
    # para "e0-d5-..." e "E0:D5:..." caírem no mesmo grupo.
    df["mac_address"] = (
        df["mac_address"].astype(str).str.upper().str.strip().str.replace("-", ":", regex=False)
    )

    # O CSV não tem fuso: dizemos que é o horário local da coleta e convertemos para UTC.
    antes_fuso = len(df)
    df["created_at"] = (
        df["created_at"]
        .dt.tz_localize(FUSO_COLETA, ambiguous="NaT", nonexistent="NaT")
        .dt.tz_convert("UTC")
    )
    df = df.dropna(subset=["created_at"])
    if len(df) < antes_fuso:
        print(f"[Aviso] {antes_fuso - len(df)} linha(s) descartada(s) por horário ambíguo/inexistente no fuso.")

    for coluna in metricas_disponiveis(df):
        df[coluna] = para_numero(df[coluna])

    nulos = df[metricas_disponiveis(df)].isna().sum()
    if nulos.any():
        print(f"[Aviso] Valores não numéricos (viraram vazio) por coluna:\n{nulos[nulos > 0].to_string()}")

    df = df.drop_duplicates(subset=["mac_address", "created_at"])
    print(f"[TRANSFORM] {len(df)} registros válidos.")
    print(f"[DEBUG] Período: {df['created_at'].min()} -> {df['created_at'].max()}")
    return df


def faixa(m, metrica):
    """
    Mínimo e máximo da métrica para cada linha de m: vêm do banco (por MAC)
    ou, se o MAC não está no banco, do padrão da tabela METRICAS.
    """
    _, _, padrao_minimo, padrao_maximo = METRICAS[metrica]
    minimos, maximos = [], []
    for mac in m.index.get_level_values("mac_address"):
        dados = LIMITES.get(mac, {}).get(metrica, {})
        minimos.append(dados.get("minimo", padrao_minimo))
        maximos.append(dados.get("maximo", padrao_maximo))

    minimo = pd.Series(minimos, index=m.index, dtype=float)
    maximo = pd.Series(maximos, index=m.index, dtype=float)
    return minimo, maximo


def nota(valor, minimo, maximo, sobe_com_valor):
    """
    Transforma o valor em uma nota de 0 a 100 usando a faixa [mínimo, máximo].
    sobe_com_valor=True : no mínimo vale 0 e no máximo vale 100.
    sobe_com_valor=False: no mínimo vale 100 e no máximo vale 0.
    """
    largura = (maximo - minimo).where(maximo > minimo)  # faixa inválida vira NaN (e é ignorada)
    posicao = ((valor - minimo) / largura).clip(0, 1)   # 0 = no mínimo, 1 = no máximo
    return (posicao if sobe_com_valor else 1 - posicao) * 100


def calcular_scores(m):
    """
    Recebe métricas já resumidas (uma linha por servidor, ou por servidor e bucket)
    e acrescenta duas notas de 0 a 100. Cada métrica é medida dentro da faixa
    [mínimo, máximo] do banco:

    - termometro = média de: CPU usada, RAM usada e disco usado.
                   MAIOR = MAIS SOBRECARREGADO (pior).
    - eficiencia = média de: ausência de perda de pacotes e equilíbrio entre os bytes
                   que entram e os bytes que saem.
                   MAIOR = MAIS EFICIENTE (melhor).
    """
    m = m.copy()

    def nota_da(metrica, sobe_com_valor):
        minimo, maximo = faixa(m, metrica)
        return nota(m[metrica], minimo, maximo, sobe_com_valor)

    m["termometro"] = pd.concat(
        [
            nota_da("cpu_use_percent", True),    # mais CPU usada = mais quente
            nota_da("ram_use_percent", True),    # mais RAM usada = mais quente
            nota_da("disk_use_percent", True),   # mais disco usado = mais quente
        ],
        axis=1,
    ).mean(axis=1)

    # Equilíbrio da rede: menor valor / maior valor entre bytes enviados e recebidos.
    #   100 = entrada e saída iguais; perto de 0 = só entra ou só sai.
    # Sem nenhum tráfego não há desequilíbrio, então a nota é 100.
    menor = m[["network_sent", "network_received"]].min(axis=1)
    maior = m[["network_sent", "network_received"]].max(axis=1)
    equilibrio = (menor / maior.where(maior > 0)).fillna(1.0) * 100
    equilibrio = equilibrio.where(m[["network_sent", "network_received"]].notna().all(axis=1))

    m["eficiencia"] = pd.concat(
        [nota_da("package_drop_total", False), equilibrio], axis=1
    ).mean(axis=1)

    return m


def montar_graficos(df, metricas):
    """
    Série temporal para os dois gráficos: um ponto a cada BUCKET_MINUTOS, cobrindo
    JANELA_HORAS. Em cada ponto: meio-termo das leituras de cada servidor (MAC) e, depois,
    meio-termo entre os servidores. Pontos sem nenhuma leitura valem 0 (como no exemplo).

    O gráfico termina na última leitura que temos.
    """
    df = df.copy()
    freq = f"{BUCKET_MINUTOS}min"
    df["bucket"] = df["created_at"].dt.floor(freq)

    fim = df["bucket"].max()
    inicio = fim - pd.Timedelta(hours=JANELA_HORAS)
    grade = pd.date_range(inicio, fim, freq=freq)

    df = df[(df["bucket"] >= inicio) & (df["bucket"] <= fim)]
    if df.empty:
        serie = pd.DataFrame(0.0, index=grade, columns=["termometro", "eficiencia"])
    else:
        por_servidor = meio_termo_por_grupo(df, ["bucket", "mac_address"], metricas)
        por_servidor = calcular_scores(por_servidor).reset_index()

        grupos = por_servidor.groupby("bucket")[["termometro", "eficiencia"]]
        serie = ((grupos.mean() + grupos.median()) / 2).reindex(grade).fillna(0)

    labels = [iso_utc(ts) for ts in serie.index]
    return {
        "thermometer_health": {"labels": labels, "data": [inteiro(v) for v in serie["termometro"]]},
        "server_efficiency": {"labels": labels, "data": [inteiro(v) for v in serie["eficiencia"]]},
    }


def resumir_instancias(df, metricas):
    """
    Uma linha por servidor (MAC), com as métricas dos últimos BUCKET_MINUTOS minutos dele
    (meio-termo, para um pico isolado não assustar). Todo servidor com leitura conta como ativo.
    """
    df = df.copy()
    df["ultima_leitura"] = df.groupby("mac_address")["created_at"].transform("max")
    recentes = df[df["created_at"] > df["ultima_leitura"] - pd.Timedelta(minutes=BUCKET_MINUTOS)]

    m = meio_termo_por_grupo(recentes, ["mac_address"], metricas)
    m = calcular_scores(m)
    m["ultima_leitura"] = df.groupby("mac_address")["created_at"].max()
    m["ativa"] = True
    return m.sort_index()


def montar_alertas(m):
    """
    Gera um alerta quando uma métrica de um servidor ATIVO sai da faixa [mínimo, máximo]
    cadastrada no banco, ou quando chega a 75% do máximo. O metric_id é o id da métrica
    (tabela metrica) daquele servidor. O alert_type indica o tipo:
      -1 = abaixo do mínimo | 0 = próximo do máximo (>= 75%) | 1 = acima do máximo
    """
    alertas = []
    ativos = m[m["ativa"]]
    sem_cadastro = set()

    for metrica, (nome, unidade_padrao, _, _) in METRICAS.items():
        minimo, maximo = faixa(ativos, metrica)

        for mac in ativos.index:
            dados = LIMITES.get(mac, {}).get(metrica)
            if dados is None:
                sem_cadastro.add(mac)  # sem metrica.id não dá para montar o alerta
                continue

            valor = ativos.at[mac, metrica]
            limite_min, limite_max = minimo[mac], maximo[mac]
            largura = limite_max - limite_min
            if pd.isna(valor) or pd.isna(largura) or largura <= 0:
                continue

            if valor > limite_max:
                tipo = ALERTA_ACIMA_MAXIMO
                lado, frase, limite = "acima do máximo", "ultrapassou o limite máximo", limite_max
            elif valor < limite_min:
                tipo = ALERTA_ABAIXO_MINIMO
                lado, frase, limite = "abaixo do mínimo", "ficou abaixo do limite mínimo", limite_min
            elif valor >= limite_max * PROXIMO_MAXIMO_PCT:
                tipo = ALERTA_PROXIMO_MAXIMO
                lado, frase, limite = "próximo do máximo", "está próximo do limite máximo", limite_max
            else:
                continue

            unidade = dados.get("unidade", unidade_padrao)
            alertas.append({
                "title": f"{nome} {frase}",
                "description": (
                    f"{nome} em {numero(valor)} {unidade}, "
                    f"{lado} configurado ({numero(limite)} {unidade})."
                ),
                "metric_id": dados["metrica_id"],
                "alert_type": tipo,  # -1 abaixo do mínimo | 0 próximo do máximo | 1 acima do máximo
                "created_at": iso_utc(ativos.at[mac, "ultima_leitura"]),
                "_servidor": mac,
            })

    if sem_cadastro:
        print(f"[Aviso] Servidores sem métricas no banco (alertas ignorados): {sorted(sem_cadastro)}")

    # Mais recentes primeiro
    alertas.sort(key=lambda a: a["created_at"], reverse=True)
    return alertas


def montar_dashboard(df):
    """
    Devolve dois dicionários:
      - dashboard: o que o dashboard consome (chave "dashboard")
      - alertas:   o que o envio de alertas consome (chave "alert_sender_data")
    """
    metricas = metricas_disponiveis(df)

    graficos = montar_graficos(df, metricas)
    m = resumir_instancias(df, metricas)
    alertas = montar_alertas(m)

    instancias = []
    for mac, linha in m.iterrows():
        ativa = bool(linha["ativa"])
        instancias.append({
            "name": nome_servidor(mac),
            "isActive": ativa,
            "cpu_percent": inteiro(linha["cpu_use_percent"]) if ativa else 0,
            "ram_percent": inteiro(linha["ram_use_percent"]) if ativa else 0,
            "disk_percent": inteiro(linha["disk_use_percent"]) if ativa else 0,
            "network_sent": decimal(linha["network_sent"]) if ativa else 0,
            "network_received": decimal(linha["network_received"]) if ativa else 0,
            "package_drop": inteiro(linha["package_drop_total"]) if ativa else 0,
            "lastest_update": iso_utc(linha["ultima_leitura"]),
        })

    ativas = m[m["ativa"]]
    eficiencias = ativas["eficiencia"].dropna()
    termometros = ativas["termometro"].dropna()
    kpis = {
        "count_server": int(len(m)),
        "count_server_active": int(len(ativas)),
        "count_server_alert": len({a["_servidor"] for a in alertas}),
        # MAC do servidor ativo com o maior termômetro; null se não há servidor ativo
        "server_termometro": termometros.idxmax() if len(termometros) else None,
        # MAC do servidor ativo com a menor eficiência (null se não há servidor ativo)
        "server_efficiency": eficiencias.idxmin() if len(eficiencias) else None,
    }

    for alerta in alertas:
        del alerta["_servidor"]

    dashboard = {"dashboard": {"charts": graficos, "instances": instancias, "kpis": kpis}}
    return dashboard, {"alert_sender_data": alertas}


# ==============================================================================
# 3.1 TRANSFORM - DASH NOC ESPECÍFICA (gráfico principal + KPIs)
# ==============================================================================
def limites_do_servidor(mac, metrica):
    """Mínimo e máximo de UMA métrica de UM servidor (banco ou, se não houver, o padrão)."""
    _, _, padrao_minimo, padrao_maximo = METRICAS[metrica]
    dados = LIMITES.get(mac, {}).get(metrica, {})
    return dados.get("minimo", padrao_minimo), dados.get("maximo", padrao_maximo)


def classificar_valor(valor, minimo, maximo):
    """
    Mesma regra de montar_alertas, para um valor só:
      1 = acima do máximo | -1 = abaixo do mínimo | 0 = >= 75% do máximo | None = normal.
    """
    if pd.isna(valor) or pd.isna(minimo) or pd.isna(maximo) or maximo <= minimo:
        return None
    if valor > maximo:
        return ALERTA_ACIMA_MAXIMO
    if valor < minimo:
        return ALERTA_ABAIXO_MINIMO
    if valor >= maximo * PROXIMO_MAXIMO_PCT:
        return ALERTA_PROXIMO_MAXIMO
    return None


STATUS_POR_TIPO = {
    ALERTA_ACIMA_MAXIMO: "critical",
    ALERTA_PROXIMO_MAXIMO: "warning",
    ALERTA_ABAIXO_MINIMO: "low",
}


def ou_none(valor):
    """Número com 2 casas para o JSON; vazio (NaN) vira null."""
    return None if pd.isna(valor) else round(float(valor), 2)


def montar_noc(df):
    """
    JSON da dash NOC específica de UMA empresa. Para cada servidor (MAC) e cada métrica:
      - chart: série dos últimos JANELA_NOC_MINUTOS, um ponto a cada BUCKET_NOC_SEGUNDOS
               (meio-termo das leituras do intervalo; intervalo sem leitura = null);
      - min/max: limites cadastrados no banco (as linhas tracejadas do gráfico);
      - kpis: status, atual, maior e menor registro da janela, alertas críticos de hoje
              e quando foi o último alerta.
    "Alerta" aqui é a mesma regra de montar_alertas, aplicada a cada intervalo do gráfico.
    "Hoje" é o dia no fuso da coleta (FUSO_COLETA).
    """
    metricas = metricas_disponiveis(df)

    df = df.copy()
    freq = f"{BUCKET_NOC_SEGUNDOS}s"
    df["bucket"] = df["created_at"].dt.floor(freq)

    fim = df["bucket"].max()
    inicio = fim - pd.Timedelta(minutes=JANELA_NOC_MINUTOS)
    grade = pd.date_range(inicio, fim, freq=freq)
    inicio_hoje = fim.tz_convert(FUSO_COLETA).normalize().tz_convert("UTC")

    # Uma linha por (servidor, intervalo do gráfico) com o histórico inteiro que temos.
    por_bucket = meio_termo_por_grupo(df, ["mac_address", "bucket"], metricas)
    atuais = resumir_instancias(df, metricas)  # valor "atual" de cada servidor

    servidores = {}
    for mac, historico in por_bucket.groupby(level="mac_address"):
        historico = historico.droplevel("mac_address")
        janela = historico.reindex(grade)               # buracos viram NaN
        hoje = historico[historico.index >= inicio_hoje]

        metricas_noc = {}
        for coluna, (nome, unidade_padrao, _, _) in METRICAS.items():
            minimo, maximo = limites_do_servidor(mac, coluna)
            dados_banco = LIMITES.get(mac, {}).get(coluna, {})

            serie = janela[coluna]
            valores = historico[coluna].dropna()

            tipos = valores.map(lambda v: classificar_valor(v, minimo, maximo)).dropna()
            tipos_hoje = tipos[tipos.index >= inicio_hoje]
            ultimo_alerta = tipos.index.max() if len(tipos) else None

            atual = atuais.at[mac, coluna] if coluna in atuais.columns else float("nan")
            tipo_atual = classificar_valor(atual, minimo, maximo)

            metricas_noc[coluna] = {
                "label": nome,
                "unit": dados_banco.get("unidade", unidade_padrao),
                "metric_id": dados_banco.get("metrica_id"),
                "min": ou_none(minimo),
                "max": ou_none(maximo),
                "chart": [ou_none(v) for v in serie],
                "kpis": {
                    "status": "unknown" if pd.isna(atual) else STATUS_POR_TIPO.get(tipo_atual, "normal"),
                    "current": ou_none(atual),
                    "highest": ou_none(serie.max()),
                    "lowest": ou_none(serie.min()),
                    "critical_alerts_today": int((tipos_hoje == ALERTA_ACIMA_MAXIMO).sum()),
                    "last_alert_at": iso_utc(ultimo_alerta) if ultimo_alerta is not None else None,
                },
            }

        servidores[mac] = {
            "name": nome_servidor(mac),
            "last_update": iso_utc(atuais.at[mac, "ultima_leitura"]),
            "metrics": metricas_noc,
        }

    return {
        "noc": {
            "generated_at": iso_utc(pd.Timestamp.now(tz="UTC")),
            "window_minutes": JANELA_NOC_MINUTOS,
            "bucket_seconds": BUCKET_NOC_SEGUNDOS,
            "labels": [iso_utc(ts) for ts in grade],
            "servers": servidores,
        }
    }


# ==============================================================================
# 4. LOAD
# ==============================================================================
def chave_da_empresa(empresa_id):
    """gold/<id_da_empresa>.json (dashboard)"""
    return f"{PASTA_GOLD}{empresa_id}.json"


def chave_alertas_da_empresa(empresa_id):
    """alerts/<id_da_empresa>.json (envio de alertas)"""
    return f"{PASTA_ALERTAS}{empresa_id}.json"


def chave_noc_da_empresa(empresa_id):
    """noc/<id_da_empresa>.json (dash NOC específica)"""
    return f"{PASTA_NOC}{empresa_id}.json"


def salvar_json_no_s3(s3_client, dados, chave_s3):
    s3_client.put_object(
        Bucket=BUCKET_GOLD,
        Key=chave_s3,
        Body=json.dumps(dados, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"[LOAD] JSON salvo em: s3://{BUCKET_GOLD}/{chave_s3}")


# ==============================================================================
# 5. ORQUESTRAÇÃO / FLUXO PRINCIPAL
# ==============================================================================
def executar_gold():
    """Silver (CSVs detalhados) + limites lidos do banco -> cálculos -> Gold (dashboard + alertas, um JSON de cada por empresa)."""
    global LIMITES, EMPRESAS
    try:
        if not BUCKET_SILVER or not BUCKET_GOLD:
            raise ValueError("Defina as variáveis S3_BUCKET_SILVER e S3_BUCKET_GOLD.")

        s3_client = boto3.client("s3")

        LIMITES, EMPRESAS = carregar_limites()
        if not EMPRESAS:
            raise ValueError("Nenhum servidor cadastrado no banco (tabela instancia).")

        df = carregar_silver(s3_client)
        if df.empty:
            print("[Info] Fluxo interrompido: nenhum dado para processar.")
            return

        df = preparar_dados(df)
        if df.empty:
            print("[Info] Nenhum registro válido após o preparo dos dados: nada foi gravado.")
            return

        # Servidores que não estão no banco não têm empresa: não dá para saber em qual JSON entram.
        df["empresa_id"] = df["mac_address"].map(EMPRESAS)
        sem_empresa = sorted(df.loc[df["empresa_id"].isna(), "mac_address"].unique())
        if sem_empresa:
            print(f"[Aviso] Servidores sem empresa no banco (ignorados): {sem_empresa}")
        df = df.dropna(subset=["empresa_id"])
        if df.empty:
            print("[Info] Nenhum servidor com empresa cadastrada: nada foi gravado.")
            return

        # Um JSON por empresa: cada um só enxerga os servidores da própria empresa.
        for empresa_id, df_empresa in df.groupby("empresa_id"):
            df_empresa = df_empresa.drop(columns="empresa_id")
            dashboard, alertas = montar_dashboard(df_empresa)
            salvar_json_no_s3(s3_client, dashboard, chave_da_empresa(empresa_id))
            salvar_json_no_s3(s3_client, alertas, chave_alertas_da_empresa(empresa_id))
            salvar_json_no_s3(s3_client, montar_noc(df_empresa), chave_noc_da_empresa(empresa_id))

        print("\n[SUCESSO] Pipeline Silver -> Gold executado com êxito!")

    except (BotoCoreError, ClientError) as err:
        print(f"[ERRO AWS] Falha na comunicação com o serviço S3: {err}")
        raise  # a Lambda registra a execução como ERRO
    except Exception as err:
        print(f"[ERRO GOLD] Falha durante a execução do pipeline: {err}")
        raise


# ==============================================================================
# 6. PONTO DE ENTRADA DA LAMBDA
# ==============================================================================
def lambda_handler(event, context):
    """Chamada pela AWS quando um CSV novo chega em silver/detalhado/."""
    executar_gold()
    return {"statusCode": 200, "body": "Gold atualizado"}


if __name__ == "__main__":
    executar_gold()
