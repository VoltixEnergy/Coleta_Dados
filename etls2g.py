import os
import io
import json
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
PASTA_COMPARACAO = "gold/comparacao/"

FUSO_COLETA = "America/Sao_Paulo"

JANELA_HORAS = 1          # quanto tempo para trás o gráfico mostra
BUCKET_MINUTOS = 5        # cada ponto do gráfico resume 5 minutos
INATIVO_APOS_MIN = 60     # sem leitura há mais que isso = servidor inativo
MAX_ARQUIVOS_SILVER = 20 # lê no máximo os 200 arquivos mais recentes do Silver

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

# Preenchido na execução com o mínimo e o máximo de cada métrica, lidos do banco:

LIMITES = {}

# Preenchido na execução: a empresa dona de cada servidor.   


EMPRESAS = {}
# Mapa empresa_id -> nome (preenchido ao carregar do banco)
EMPRESAS_NOMES = {}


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


def _safe_name(s):
    """Sanitiza um valor para uso em nome de arquivo/S3 key."""
    if s is None:
        return "unknown"
    nome = str(s)
    # substitui caracteres problemáticos
    for bad in [":", "/", "\\\\", " ", "#", "?", "&", "%", "$", "@", "!", "*", '"', "'", "`", "<", ">", "|", "{", "}", "[", "]", "+", "="]:
        nome = nome.replace(bad, "_")
    # limita tamanho
    return nome[:200]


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
        lista_dfs.append(pd.read_csv(io.BytesIO(resposta["Body"].read()), sep=";"))

    df = pd.concat(lista_dfs, ignore_index=True)
    print(f"[EXTRACT] {len(arquivos)} arquivo(s) lido(s), {len(df)} registros.")
    return df


def carregar_ultimas_execucoes(s3_client):

    arquivos = []

    paginator = s3_client.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET_SILVER,
        Prefix=PREFIXO_SILVER
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                arquivos.append(obj)


    if len(arquivos) < 2:
        print("[Aviso] Não existem arquivos suficientes para comparação.")
        return None, None


    # Ordena do mais antigo para o mais recente
    arquivos.sort(
        key=lambda x: x["LastModified"]
    )

    arquivo_anterior = arquivos[-2]["Key"]
    arquivo_atual = arquivos[-1]["Key"]

    def ler_arquivo(chave):

        resposta = s3_client.get_object(
            Bucket=BUCKET_SILVER,
            Key=chave
        )

        return pd.read_csv(
            io.BytesIO(resposta["Body"].read()),
            sep=";"
        )


    df_anterior = ler_arquivo(arquivo_anterior)
    df_atual = ler_arquivo(arquivo_atual)

    # Normaliza o formato do MAC nos dataframes lidos para garantir que o mapeamento
    # EMPRESAS[mac] funcione (formato E0:D5:...). Não alteramos mais nada.
    def _normalizar_mac_col(df):
        if "mac_address" in df.columns:
            df = df.copy()
            # Usa formatar_mac para garantir o mesmo formato que o banco (XX:YY:...)
            df["mac_address"] = df["mac_address"].apply(formatar_mac)
        else:
            print("[Aviso] Arquivo de comparação sem coluna 'mac_address'.")
        return df

    df_anterior = _normalizar_mac_col(df_anterior)
    df_atual = _normalizar_mac_col(df_atual)

    return df_anterior, df_atual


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

        # Tenta ler também o nome da empresa com um JOIN; se a tabela 'empresa' não existir
        # ou ocorrer erro, cai para a consulta simples (sem nomes).
        empresas = {}
        empresa_nomes = {}
        try:
            cursor.execute(
                """
                SELECT i.endereco_mac, i.empresa_id, e.nome
                FROM instancia i
                LEFT JOIN empresa e ON e.id = i.empresa_id
                WHERE i.deletado_em IS NULL
                """
            )
            linhas_inst = cursor.fetchall()
            for mac, empresa_id, empresa_nome in linhas_inst:
                empresas[formatar_mac(mac)] = str(empresa_id) if empresa_id is not None else None
                if empresa_id is not None and empresa_nome is not None:
                    empresa_nomes[str(empresa_id)] = empresa_nome
        except Exception:
            # fallback: só pega endereco_mac e empresa_id
            cursor.execute("SELECT endereco_mac, empresa_id FROM instancia WHERE deletado_em IS NULL")
            linhas_inst = cursor.fetchall()
            empresas = {formatar_mac(mac): str(empresa_id) for mac, empresa_id in linhas_inst}
            empresa_nomes = {}

        # Armazena nomes globalmente para uso na geração de JSONs
        global EMPRESAS_NOMES
        EMPRESAS_NOMES = empresa_nomes

        # Consulta as métricas como antes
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
    for mac, metrica_id, metrica, minimo, maximo, unidade in linhas:
        dados = {"metrica_id": str(metrica_id), "unidade": unidade}
        if minimo is not None:   # mínimo/máximo vazio no banco: vale o padrão da tabela METRICAS
            dados["minimo"] = float(minimo)
        if maximo is not None:
            dados["maximo"] = float(maximo)
        limites.setdefault(formatar_mac(mac), {})[metrica] = dados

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


def preparar_dados(df):
    """Confere as colunas, converte tipos e ajusta o fuso."""
    faltando = [c for c in COLUNAS_OBRIGATORIAS if c not in df.columns]
    if faltando:
        raise ValueError(f"Colunas ausentes no Silver: {faltando}")

    df = df.copy()
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")
    df = df.dropna(subset=["mac_address", "created_at"])

    # O MAC identifica o servidor: padroniza (maiúsculas e ":" como separador)
    # para "e0-d5-..." e "E0:D5:..." caírem no mesmo grupo.
    df["mac_address"] = (
        df["mac_address"].astype(str).str.upper().str.strip().str.replace("-", ":", regex=False)
    )

    # O CSV não tem fuso: dizemos que é o horário local da coleta e convertemos para UTC.
    df["created_at"] = (
        df["created_at"]
        .dt.tz_localize(FUSO_COLETA, ambiguous="NaT", nonexistent="NaT")
        .dt.tz_convert("UTC")
    )
    df = df.dropna(subset=["created_at"])

    for coluna in metricas_disponiveis(df):
        df[coluna] = pd.to_numeric(df[coluna], errors="coerce")

    df = df.drop_duplicates(subset=["mac_address", "created_at"])
    print(f"[TRANSFORM] {len(df)} registros válidos.")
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


def montar_graficos(df, metricas, agora):
    """
    Série temporal para os dois gráficos: um ponto a cada BUCKET_MINUTOS, cobrindo
    JANELA_HORAS. Em cada ponto: meio-termo das leituras de cada servidor (MAC) e, depois,
    meio-termo entre os servidores. Pontos sem nenhuma leitura valem 0 (como no exemplo).

    O gráfico termina na última leitura que temos.
    """
    df = df.copy()
    freq = f"{BUCKET_MINUTOS}min"
    df["bucket"] = df["created_at"].dt.floor(freq)

    fim = max(df["bucket"].max(), (agora - pd.Timedelta(minutes=INATIVO_APOS_MIN)).floor(freq))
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


def resumir_instancias(df, metricas, agora):
    """
    Uma linha por servidor (MAC), com as métricas dos últimos BUCKET_MINUTOS minutos dele
    (meio-termo, para um pico isolado não assustar) e se está ativo ou não.
    """
    df = df.copy()
    df["ultima_leitura"] = df.groupby("mac_address")["created_at"].transform("max")
    recentes = df[df["created_at"] > df["ultima_leitura"] - pd.Timedelta(minutes=BUCKET_MINUTOS)]

    m = meio_termo_por_grupo(recentes, ["mac_address"], metricas)
    m = calcular_scores(m)
    m["ultima_leitura"] = df.groupby("mac_address")["created_at"].max()
    m["ativa"] = (agora - m["ultima_leitura"]) <= pd.Timedelta(minutes=INATIVO_APOS_MIN)
    return m.sort_index()


def montar_alertas(m):
    """
    Gera um alerta quando uma métrica de um servidor ATIVO sai da faixa [mínimo, máximo]
    cadastrada no banco. O metric_id é o id da métrica (tabela metrica) daquele servidor.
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
                lado, frase, limite = "acima do máximo", "ultrapassou o limite máximo", limite_max
            elif valor < limite_min:
                lado, frase, limite = "abaixo do mínimo", "ficou abaixo do limite mínimo", limite_min
            else:
                continue

            unidade = dados.get("unidade", unidade_padrao)
            alertas.append({
                "title": f"{nome} {frase}",
                "description": (
                    f"{nome_servidor(mac)}: {nome} em {numero(valor)} {unidade}, "
                    f"{lado} configurado ({numero(limite)} {unidade})."
                ),
                "metric_id": dados["metrica_id"],
                "created_at": iso_utc(ativos.at[mac, "ultima_leitura"]),
                "_servidor": mac,  # só para contar; removido depois
            })

    if sem_cadastro:
        print(f"[Aviso] Servidores sem métricas no banco (alertas ignorados): {sorted(sem_cadastro)}")

    # Mais recentes primeiro
    alertas.sort(key=lambda a: a["created_at"], reverse=True)
    return alertas


def montar_dashboard(df, agora):
    """
    Devolve dois dicionários:
      - dashboard: o que o dashboard consome (chave "dashboard")
      - alertas:   o que o envio de alertas consome (chave "alert_sender_data")
    """
    metricas = metricas_disponiveis(df)

    graficos = montar_graficos(df, metricas, agora)
    m = resumir_instancias(df, metricas, agora)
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
    kpis = {
        "count_server": int(len(m)),
        "count_server_active": int(len(ativas)),
        "count_server_alert": len({a["_servidor"] for a in alertas}),
        # maior nota do termômetro (o servidor mais "quente") entre os servidores ativos
        "server_termometro": inteiro(ativas["termometro"].max()) if len(ativas) else 0,
        # MAC do servidor ativo com a menor eficiência (null se não há servidor ativo)
        "server_efficiency": eficiencias.idxmin() if len(eficiencias) else None,
    }

    for alerta in alertas:
        del alerta["_servidor"]

    dashboard = {"dashboard": {"charts": graficos, "instances": instancias, "kpis": kpis}}
    return dashboard, {"alert_sender_data": alertas}


def comparar_metricas(df_anterior, df_atual):
    """
    Compara a coleta anterior com a atual
    por servidor (MAC).
    """

    comparacao = df_atual.merge(
        df_anterior,
        on="mac_address",
        suffixes=("_atual", "_anterior")
    )


    comparacao["variacao_cpu"] = (
        comparacao["cpu_use_percent_atual"]
        -
        comparacao["cpu_use_percent_anterior"]
    )


    comparacao["variacao_ram"] = (
        comparacao["ram_use_percent_atual"]
        -
        comparacao["ram_use_percent_anterior"]
    )


    comparacao["variacao_disco"] = (
        comparacao["disk_use_percent_atual"]
        -
        comparacao["disk_use_percent_anterior"]
    )


    comparacao["variacao_rede_enviada"] = (
        comparacao["network_sent_atual"]
        -
        comparacao["network_sent_anterior"]
    )


    comparacao["variacao_rede_recebida"] = (
        comparacao["network_received_atual"]
        -
        comparacao["network_received_anterior"]
    )


    comparacao["variacao_pacotes_perdidos"] = (
        comparacao["package_drop_total_atual"]
        -
        comparacao["package_drop_total_anterior"]
    )

    # Associa a empresa de cada servidor (mapa carregado do banco via carregar_limites)
    # Nota: EMPRESAS tem chaves no formato padronizado (E0:D5:...).
    comparacao["empresa_id"] = comparacao["mac_address"].map(EMPRESAS)

    sem_empresa = sorted(comparacao.loc[comparacao["empresa_id"].isna(), "mac_address"].unique())
    if sem_empresa:
        print(f"[Aviso] Servidores sem empresa no banco (serão gravados em 'sem_empresa'): {sem_empresa}")

    # Não removemos as linhas sem empresa aqui: elas serão gravadas em uma pasta 'sem_empresa'.
    return comparacao

# Previsão desativada: função gerar_previsao_7_dias removida por solicitação.


# ==============================================================================
# 4. LOAD
# ==============================================================================
def chave_da_empresa(empresa_id):
    """gold/<id_da_empresa>.json (dashboard)"""
    return f"{PASTA_GOLD}{empresa_id}.json"


def chave_alertas_da_empresa(empresa_id):
    """alerts/<id_da_empresa>.json (envio de alertas)"""
    return f"{PASTA_ALERTAS}{empresa_id}.json"


def salvar_json_no_s3(s3_client, dados, chave_s3):
    s3_client.put_object(
        Bucket=BUCKET_GOLD,
        Key=chave_s3,
        Body=json.dumps(dados, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"[LOAD] JSON salvo em: s3://{BUCKET_GOLD}/{chave_s3}")

# Comparacão

def salvar_comparacao_json(s3_client, df, ultima_leitura_map=None, ativa_map=None):
    """
    Agrupa a comparação por empresa e grava um JSON por empresa em
    <PASTA_COMPARACAO><empresa_id>.json contendo um array de objetos com as chaves:
      servidor, atual, penultima, variacao
    Retorna o dicionário de agrupamento também para uso interno.
    """
    grupos = {}
    if df is None or df.empty:
        print("[Info] Nenhuma comparação disponível para agrupar.")
        return grupos

    for _, linha in df.iterrows():
        empresa = linha.get("empresa_id")
        key = str(empresa) if pd.notna(empresa) else "sem_empresa"

        # servidor (fallback para MAC caso instancia_id_atual falte)
        if "instancia_id_atual" in linha.index and pd.notna(linha.get("instancia_id_atual")):
            servidor = linha.get("instancia_id_atual")
        else:
            servidor = linha.get("mac_address")

        item = {
            "servidor": servidor,
            "mac_address": linha.get("mac_address"),
            "ultima_leitura": (ultima_leitura_map.get(linha.get("mac_address")) if ultima_leitura_map else None),
            "atual": {
                "cpu": round(float(linha.get("cpu_use_percent_atual") or 0), 2) if pd.notna(linha.get("cpu_use_percent_atual")) else None,
                "ram": round(float(linha.get("ram_use_percent_atual") or 0), 2) if pd.notna(linha.get("ram_use_percent_atual")) else None,
                "disco": round(float(linha.get("disk_use_percent_atual") or 0), 2) if pd.notna(linha.get("disk_use_percent_atual")) else None,
                "rede_enviada": round(float(linha.get("network_sent_atual") or 0), 2) if pd.notna(linha.get("network_sent_atual")) else None,
                "rede_recebida": round(float(linha.get("network_received_atual") or 0), 2) if pd.notna(linha.get("network_received_atual")) else None,
                "pacotes_perdidos": round(float(linha.get("package_drop_total_atual") or 0), 2) if pd.notna(linha.get("package_drop_total_atual")) else None,
            },
            "penultima": {
                "cpu": round(float(linha.get("cpu_use_percent_anterior") or 0), 2) if pd.notna(linha.get("cpu_use_percent_anterior")) else None,
                "ram": round(float(linha.get("ram_use_percent_anterior") or 0), 2) if pd.notna(linha.get("ram_use_percent_anterior")) else None,
                "disco": round(float(linha.get("disk_use_percent_anterior") or 0), 2) if pd.notna(linha.get("disk_use_percent_anterior")) else None,
                "rede_enviada": round(float(linha.get("network_sent_anterior") or 0), 2) if pd.notna(linha.get("network_sent_anterior")) else None,
                "rede_recebida": round(float(linha.get("network_received_anterior") or 0), 2) if pd.notna(linha.get("network_received_anterior")) else None,
                "pacotes_perdidos": round(float(linha.get("package_drop_total_anterior") or 0), 2) if pd.notna(linha.get("package_drop_total_anterior")) else None,
            },
            "variacao": {
                "cpu": round(float(linha.get("variacao_cpu") or 0), 2) if pd.notna(linha.get("variacao_cpu")) else None,
                "ram": round(float(linha.get("variacao_ram") or 0), 2) if pd.notna(linha.get("variacao_ram")) else None,
                "disco": round(float(linha.get("variacao_disco") or 0), 2) if pd.notna(linha.get("variacao_disco")) else None,
                "rede_enviada": round(float(linha.get("variacao_rede_enviada") or 0), 2) if pd.notna(linha.get("variacao_rede_enviada")) else None,
                "rede_recebida": round(float(linha.get("variacao_rede_recebida") or 0), 2) if pd.notna(linha.get("variacao_rede_recebida")) else None,
                "pacotes_perdidos": round(float(linha.get("variacao_pacotes_perdidos") or 0), 2) if pd.notna(linha.get("variacao_pacotes_perdidos")) else None,
            },
        }

        grupos.setdefault(key, []).append(item)

    # Grava um arquivo por empresa contendo apenas a lista de comparações
    for empresa_key, items in grupos.items():
        chave = f"{PASTA_COMPARACAO}{empresa_key}.json"
        s3_client.put_object(
            Bucket=BUCKET_GOLD,
            Key=chave,
            Body=json.dumps(items, ensure_ascii=False, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
        print(f"[SUCESSO] Comparação por empresa salva em: s3://{BUCKET_GOLD}/{chave}")

    print(f"[INFO] Comparação agrupada por {len(grupos)} empresa(s).")
    return grupos

def salvar_comparacao_gold(s3_client, df_comparacao):
    """Compatibilidade: wrapper que salva a comparação por empresa no diretório de comparações."""
    salvar_comparacao_json(s3_client, df_comparacao)


# Previsão desativada: função salvar_previsao_json removida por solicitação.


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

        # Comparação entre última e penúltima coleta
        df_anterior, df_atual = carregar_ultimas_execucoes(s3_client)

        if df_anterior is not None and df_atual is not None:

            df_comparacao = comparar_metricas(
                    df_anterior,
                    df_atual
                )
            print(df_comparacao.columns.tolist())

            # previsao_por_empresa removed (previsões não são geradas)

        else:
            print("[Info] Comparação não realizada.")

        df = preparar_dados(df)

        agora = pd.Timestamp.now(tz="UTC")
        ultima_leitura = df["created_at"].max()
        if os.getenv("MODO_DEMO") == "1":
            # Para testes e apresentação com dados antigos: a leitura mais recente vira o "agora".
            agora = ultima_leitura
            print("[DEMO] MODO_DEMO=1: a leitura mais recente está sendo tratada como 'agora'.")
        elif agora - ultima_leitura > pd.Timedelta(minutes=INATIVO_APOS_MIN):
            print(
                f"[Aviso] Última leitura: {iso_utc(ultima_leitura)}. Agora: {iso_utc(agora)}. "
                f"Sem dados novos há mais de {INATIVO_APOS_MIN} min: todos os servidores "
                "aparecem como inativos, com valores 0."
            )

        # Servidores que não estão no banco não têm empresa: não dá para saber em qual JSON entram.
        df["empresa_id"] = df["mac_address"].map(EMPRESAS)
        sem_empresa = sorted(df.loc[df["empresa_id"].isna(), "mac_address"].unique())
        if sem_empresa:
            print(f"[Aviso] Servidores sem empresa no banco (ignorados): {sem_empresa}")
        df = df.dropna(subset=["empresa_id"])
        if df.empty:
            print("[Info] Nenhum servidor com empresa cadastrada: nada foi gravado.")
            return

        # Agora que os dados foram preparados, montamos um mapa de última leitura e atividade
        agora = pd.Timestamp.now(tz="UTC")
        ultimo_por_mac = df.groupby("mac_address")["created_at"].max()
        ultima_leitura_map = {mac: iso_utc(ts) for mac, ts in ultimo_por_mac.items()}
        ativa_map = {mac: ((agora - ts) <= pd.Timedelta(minutes=INATIVO_APOS_MIN)) for mac, ts in ultimo_por_mac.items()}

        # Salva a comparação agrupada por empresa (arquivo por empresa contendo atual/penultima/variacao)
        comparacao_por_empresa = salvar_comparacao_json(s3_client, df_comparacao, ultima_leitura_map, ativa_map)

        # Um JSON por empresa: cada um só enxerga os servidores da própria empresa.
        for empresa_id, df_empresa in df.groupby("empresa_id"):
            dashboard, alertas = montar_dashboard(df_empresa.drop(columns="empresa_id"), agora)

            # Anexa comparação e previsão ao JSON da empresa para o front consumir diretamente.
            comp_items = comparacao_por_empresa.get(str(empresa_id), []) if 'comparacao_por_empresa' in locals() else []

            combined = {
                "empresa_id": str(empresa_id),
                "empresa_nome": EMPRESAS_NOMES.get(str(empresa_id)),
                "dashboard": dashboard.get("dashboard"),
                "alert_sender_data": alertas.get("alert_sender_data"),
                "comparacao": comp_items,
            }

            salvar_json_no_s3(s3_client, combined, chave_da_empresa(empresa_id))
            # Ainda gravamos o arquivo de alertas separado para o sistema de envio de alertas
            salvar_json_no_s3(s3_client, alertas, chave_alertas_da_empresa(empresa_id))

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


