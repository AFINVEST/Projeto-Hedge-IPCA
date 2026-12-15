"""
Script de fluxos para debêntures, CRI/CRA e exceções
===================================================

Como usar:
    1. Edite a lista ASSETS.
    2. Rode:  python deb_flow.py
    3. O arquivo deb_table_c_exc.csv é gerado igual antes.

Requisitos:
    pip install pandas selenium undetected-chromedriver pandas_market_calendars bs4
"""

from __future__ import annotations
import time
import io
import random
import sys
from datetime import datetime
from pathlib import Path
from dataclasses import dataclass
from typing import Literal

import pandas as pd
import pandas_market_calendars as mcal
from bs4 import BeautifulSoup

from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.remote.webdriver import WebDriver
import selenium.webdriver as webdriver
import locale

# Define o locale temporariamente para pt_BR
locale.setlocale(locale.LC_TIME, 'pt_BR.UTF-8')  # Linux/Mac

# --------------------------------------------------------------------------- #
# 1. CONFIGURAÇÃO: basta mexer aqui                                          #
# --------------------------------------------------------------------------- #

LOGIN_AFINVEST = ("livia.jacob@afinvest.com.br", "AFinvest@2026")
LOGIN_XP = ("bruno.veloso@afinvest.com.br", "Afs@2023")

# Cada ativo precisa:
#   • code_xp  : o código ou ISIN usado no campo da calculadora da XP
#   • tab      : "DEB", "CRI" ou "CRA"  → botão de seleção na XP
#   • label    : como deve aparecer na coluna 'Ativo' (igual ao script antigo)
#   • rate_src : "scrape"  -> busca a taxa na página da AFinvest
#                "manual"  -> usa o valor definido em `rate`
#   • url      : (somente se rate_src=="scrape") URL da página interna AFinvest
#   • rate     : (somente se rate_src=="manual") taxa % a.a.

ASSETS: list[dict] = [

    # --------- EXCEÇÕES FIXAS (buscam taxa no site) ------------------------
    #dict(code_xp="BRFS31", tab="DEB",
    #     label="BRFS31", rate_src="scrape",
    #     url="https://afinvest.com.br/interno/relatorios/detalhes-de-ativos?id=6410&codativo=BRFS31"),

    #dict(code_xp="IPIPA5", tab="DEB",
    #     label="IPIPA5", rate_src="scrape",
    #     url="https://afinvest.investinghub.com.br/detalhes-de-ativos?asset_id=42441&active_key=geral&geral_product_type_id=1"),

    dict(code_xp="TBCR18", tab="DEB",
         label="TBCR18", rate_src="scrape",
         url="https://afinvest.investinghub.com.br/detalhes-de-ativos?asset_id=6219&active_key=geral&geral_product_type_id=1"),

    #dict(code_xp="ITPE13", tab="DEB",
    #     label="ITPE13", rate_src="scrape",
    #     url="https://afinvest.com.br/interno/relatorios/detalhes-de-ativos?id=10833&codativo=ITPE13"),

    # --------- ATIVOS CASUAIS (taxa informada manualmente) ----------------- (Manter ordem de DEB, CRI, CRA)
    #dict(code_xp="ENMTB3", tab="DEB",
    #     label="ENMTB3", rate_src="manual", rate=7.3204),

    #dict(code_xp="CPLD37", tab="DEB",
    #     label="CPLD37", rate_src="manual", rate=7.0728),

    # dict(code_xp ="ECHP11", tab="DEB",
    #     label="ECHP11", rate_src="manual", rate=8.214500),

    # dict(code_xp="FBRI13", tab="DEB",
    #     label="FBRI13", rate_src="manual", rate=7.9328),

    # dict(code_xp="EQPA18", tab="DEB",
    #     label="EQPA18", rate_src="manual", rate=7.7530),

    # dict(code_xp="CPLD29", tab="DEB",
    #     label="CPLD29", rate_src="manual", rate=7.6122),

    #dict(code_xp="CTEE29", tab="DEB",
    #     label="CTEE29", rate_src="manual", rate=7.0119),
#
    #dict(code_xp="IGSN15", tab="DEB",
    #     label="IGSN15", rate_src="manual", rate=9.2620),
#
    #dict(code_xp="HARG11", tab="DEB",
    #     label="HARG11", rate_src="manual", rate=7.6698),
#
    #dict(code_xp="HBSA11", tab="DEB",
    #     label="HBSA11", rate_src="manual", rate=7.9796),
#
    #dict(code_xp="HVSP11", tab="DEB",
    #     label="HVSP11", rate_src="manual", rate=7.808900),
#
    #dict(code_xp="SUMI17", tab="DEB",
    #     label="SUMI17", rate_src="manual", rate=9.6751),
#
    #dict(code_xp="CGOS16", tab="DEB",
    #     label="CGOS16", rate_src="manual", rate=7.4127),

    # --------- EXCEÇÕES FIXAS (buscam taxa no site) ------------------------
#    dict(code_xp="21F0189140", tab="CRI",
#         label="CRI Vic Engenharia 1ª Emissão", rate_src="scrape",
#         url="https://afinvest.com.br/interno/relatorios/detalhes-de-ativos?id=9081&codativo=CRI%20Vic%20Engenharia%201%C2%AA%20Emiss%C3%A3o"),

    dict(code_xp="21I0605705", tab="CRI",
         label="CRI BEM BRASIL - SET/2029 (21I0605705)", rate_src="scrape",
         url="https://afinvest.investinghub.com.br/detalhes-de-ativos?asset_id=38&active_key=geral&geral_product_type_id=1"),

    dict(code_xp="CRA021000SA", tab="CRA",
         label="CRA AÇO VERDE - ABR/2031 (CRA021000SA)", rate_src="scrape",
         url="https://afinvest.investinghub.com.br/detalhes-de-ativos?asset_id=1968&active_key=geral&geral_product_type_id=1"),
]

# Arquivos de entrada/saída
CSV_DEB = Path("Dados/tabela_debentures222.csv")  # já existente
CSV_OUT = Path("Dados/deb_table_c_exc3.csv")

# --------------------------------------------------------------------------- #
# 2. AUXILIARES                                                               #
# --------------------------------------------------------------------------- #


def start_driver() -> WebDriver:
    opts = webdriver.ChromeOptions()
    opts.add_argument("--window-size=1600,1000")
    return webdriver.Chrome(options=opts)


def wait_click(wd, locator, t=15):
    WebDriverWait(wd, t).until(EC.element_to_be_clickable(locator)).click()


def scrape_rate(driver: WebDriver, url: str, max_try: int = 10) -> float:
    """
    Captura a taxa MTM no novo site da AFinvest.

    Ordem de prioridade:
    1. ANBIMA
    2. BTG
    3. XP
    """

    fontes = [
        ("ANBIMA", "taxa_mtm_anbima"),
        ("BTG", "taxa_mtm_btg"),
        ("XP", "taxa_mtm_xp"),
    ]

    for attempt in range(1, max_try + 1):
        driver.get(url)
        time.sleep(5)

        for fonte, elemento_id in fontes:
            elementos = driver.find_elements(By.ID, elemento_id)

            if not elementos:
                continue

            rate_txt = elementos[0].text.strip()

            if rate_txt in ("", "--", "-", "N/A"):
                continue

            try:
                taxa = float(
                    rate_txt.replace("%", "").replace(",", ".")
                )
            except ValueError:
                continue

            print(f"Taxa {fonte} encontrada: {taxa}%")
            return taxa

        print(
            f"[tentativa {attempt}/{max_try}] "
            "Nenhuma taxa MTM válida encontrada."
        )

        time.sleep(5)

    raise ValueError(
        f"Não foi possível capturar a taxa em '{url}' "
        f"após {max_try} tentativas."
    )


def xp_select_tab(driver: WebDriver, tab: str):
    """tab ∈ {'DEB','CRI','CRA'}"""
    tab_map = {"DEB": "DEBENTURE", "CRI": "CRI", "CRA": "CRA"}
    testid = tab_map[tab]
    wait_click(driver, (By.XPATH, f"//button[@data-testid='{testid}']"))


def xp_calculate(driver: WebDriver, code: str, rate: float) -> pd.DataFrame:
    input_id = {
        "DEB": "react-select-2-input",
        "CRI": "react-select-3-input",
        "CRA": "react-select-4-input",
    }
    # detect aba atual olhando qual input existe
    time.sleep(2)
    for tab_key, html_id in input_id.items():
        if driver.find_elements(By.ID, html_id):
            active_tab = tab_key
            break
    else:
        raise RuntimeError("Aba da calculadora XP não identificada.")

    campo = driver.find_element(By.ID, input_id[active_tab])
    campo.send_keys(code)
    time.sleep(0.8)
    campo.send_keys(Keys.ENTER)

    campo_taxa = driver.find_element(By.ID, "rate")
    campo_taxa.clear()
    time.sleep(0.3)
    campo_taxa.send_keys(Keys.BACKSPACE * 100 +
                         f"{rate:.2f}".replace(".", ","))

    wait_click(
        driver, (By.XPATH, "//button[@data-testid='calculator_submit_button']"))
    time.sleep(2)

    tabela = WebDriverWait(driver, 10).until(
        EC.presence_of_element_located((By.CLASS_NAME, "sc-1vu2ca6-4"))
    )
    linhas = tabela.find_elements(By.TAG_NAME, "tr")
    dados = [
        [td.text for td in ln.find_elements(By.TAG_NAME, "td")]
        for ln in linhas if ln.find_elements(By.TAG_NAME, "td")
    ]
    print(
        f"Capturando {len(dados)} linhas da tabela de {active_tab} - {code} - ({rate:.2f}%)")
    print(f"  {dados[0]}")
    print(f"  {dados[-1]}")
    return pd.DataFrame(dados, columns=["Data", "Tipo", "Valor Futuro"])

# --------------------------------------------------------------------------- #
# 3. LOGINs                                                                   #
# --------------------------------------------------------------------------- #


driver = start_driver()


def login_afinvest():
    user, pwd = LOGIN_AFINVEST
    driver.get("https://afinvest.investinghub.com.br/auth/login?redirect=%2F")
    wait = WebDriverWait(driver, 20)
    wait.until(EC.visibility_of_element_located((By.NAME, "email"))).send_keys(user)
    wait.until(EC.visibility_of_element_located((By.NAME, "password"))).send_keys(pwd)
    wait.until(EC.element_to_be_clickable((By.CSS_SELECTOR, "button[type='submit']"))).click()
    wait.until_not(EC.url_contains("/auth/login"))


def login_xp():
    user, pwd = LOGIN_XP
    driver.get("https://login-corporate.xpi.com.br/u/login?state=hKFo2SAxSUpBcktrb1FKRGZoVVRmYTg3ckMwSW1vbEZUbFI4dqFur3VuaXZlcnNhbC1sb2dpbqN0aWTZIDhDc2ZwRmN4US1WYnZsaDB5cGR5SWlDRkE1RDRXLTJjo2NpZNkgRTlORlFjUlJkdHdYOVJkOGg2alFZNTVBbldMSjBTRkQ")
    wait = WebDriverWait(driver, 20)
    wait.until(EC.presence_of_element_located(
        (By.ID, "username"))).send_keys(user)
    wait.until(EC.presence_of_element_located(
        (By.ID, "password"))).send_keys(pwd)
    wait_click(
        driver, (By.XPATH, "//button[@type='submit' and @name='action']"))
    time.sleep(3)
    # primeiro "Continuar"
    wait_click(driver, (By.XPATH, "//button[@data-testid='next-button']"))
    driver.set_window_size(400, 1300)
    driver.get(
        "https://www.xpinstitucional.com.br/plataforma/renda-fixa/#/credito-privado/calculadora")

# --------------------------------------------------------------------------- #
# 4. EXECUÇÃO                                                                 #
# --------------------------------------------------------------------------- #


try:
    driver.maximize_window()
    login_afinvest()
    # Captura todas as taxas
    for a in ASSETS:
        if a["rate_src"] == "scrape":
            a["rate"] = scrape_rate(driver, a["url"])
        # manual permanece
    login_xp()

    dfs = []
    current_tab = 'DEB'
    for a in ASSETS:
        if a["tab"] != current_tab:
            xp_select_tab(driver, a["tab"])
            current_tab = a["tab"]
        # Minimizar a janela para evitar problemas de renderização
        # driver.set_window_size(400, 1300)
        df_tmp = xp_calculate(driver, a["code_xp"], a["rate"])
        df_tmp["Ativo"] = a["label"]
        dfs.append(df_tmp)

    # Concatenar (mantém mesmo formato de antes)
    df_excecoes = pd.concat(dfs, ignore_index=True)

    # -------- tratamento igual ao script original -------------------------
    df_excecoes["Valor Futuro"] = (
        df_excecoes["Valor Futuro"]
        .str.replace(".", "", regex=False)
        .str.replace(",", ".", regex=False)
        .astype(float)
    )

    juros = df_excecoes[df_excecoes["Tipo"] == "Juros"]
    amort = df_excecoes[df_excecoes["Tipo"] != "Juros"]

    df_ja = pd.merge(
        juros[["Data", "Ativo", "Valor Futuro"]],
        amort[["Data", "Ativo", "Valor Futuro"]],
        on=["Data", "Ativo"], how="outer",
        suffixes=("_Juros", "_Amortizacao")
    )
    df_ja["Valor Futuro"] = df_ja["Valor Futuro_Juros"].fillna(
        0) + df_ja["Valor Futuro_Amortizacao"].fillna(0)
    df_ja["Tipo"] = "Juros|Amortização"

    df_final = (
        pd.concat([df_excecoes, df_ja[["Data", "Tipo", "Valor Futuro", "Ativo"]]])
          .drop_duplicates(subset=["Data", "Tipo", "Ativo"])
    )

    meses_pt_en = {"Jan": "Jan", "Fev": "Feb", "Mar": "Mar", "Abr": "Apr", "Mai": "May", "Jun": "Jun",
                   "Jul": "Jul", "Ago": "Aug", "Set": "Sep", "Out": "Oct", "Nov": "Nov", "Dez": "Dec"}
    for pt, en in meses_pt_en.items():
        df_final["Data"] = df_final["Data"].str.replace(pt, en)
    df_final["Data"] = pd.to_datetime(
        df_final["Data"], format="%d-%b-%Y", dayfirst=True)

    b3 = mcal.get_calendar("B3")
    today = datetime.now()
    df_final["Dias Úteis"] = df_final["Data"].apply(
        lambda x: len(b3.valid_days(start_date=today, end_date=x)) - 1
    )
    df_final["Dias"] = (df_final["Data"] - today).dt.days

    # tabela de taxas anuais
    taxas_anuais = {a["label"]: a["rate"]/100 if a["rate"]
                    > 1 else a["rate"] for a in ASSETS}
    df_final["Taxa"] = df_final["Ativo"].map(taxas_anuais)

    df_final = df_final.query("Tipo=='Juros|Amortização' and Dias>0")
    df_final["VP"] = df_final["Valor Futuro"] / \
        (1 + df_final["Taxa"]) ** (df_final["Dias Úteis"] / 252)

    # saída IDENTICA ao original
    deb = pd.read_csv(CSV_DEB)
    resultado = (df_final
                 .assign(**{
                     "Data": lambda d: d["Data"].dt.strftime("%d/%m/%Y"),
                     "Expectativa de juros (%)": "-",
                     "Dias entre pagamentos": "-",
                     "Juros projetados": "0",
                     "Amortizações": "0",
                     "Fluxo descontado (R$)": lambda d: d["VP"].map(lambda x: str(round(x, 2)).replace(".", ",")),
                     "Prazos (dias úteis)": df_final["Dias Úteis"],
                     "Dados do evento": df_final["Tipo"],
                     "Data de pagamento": df_final["Data"],
                 })
                 .drop(columns=["Valor Futuro", "Dias", "Taxa", "VP", "Tipo", "Dias Úteis"])
                 )
    # Renomear Data para Data de pagamento
    resultado.drop(columns=["Data"], inplace=True)
    # Transformar Data de pagamento em %d/%m/%Y
    resultado["Data de pagamento"] = pd.to_datetime(
        resultado["Data de pagamento"], format="%d-%b-%Y", dayfirst=True)
    resultado["Data de pagamento"] = resultado["Data de pagamento"].dt.strftime(
        "%d/%m/%Y")
    resultado = pd.concat([deb, resultado], ignore_index=True)
    resultado.to_csv(CSV_OUT, index=False)
    print(f"Arquivo '{CSV_OUT}' salvo com sucesso!")

finally:
    driver.quit()
    ntnb = pd.read_csv('Dados/ntnb.csv')
    ntnb['Valor presente'] = ntnb['Valor presente'].str.replace(
        '.', '').str.replace(',', '.').astype(float)
    # Passo 1: Traduzir 'J' e 'V' para texto completo
    ntnb["Tipo"] = ntnb["Tipo"].map(
        {"J": "Juros", "V": "Amortização", "A": "Amortização"})
    # Passo 2: Agrupar por Data e Ativo, agregando as colunas
    df_agrupado = ntnb.groupby(["Data", "Ativo"], as_index=False).agg({
        # Ordena para Juros|Amortização
        "Tipo": lambda x: "|".join(sorted(x.unique(), reverse=True)),
        "Dias úteis": "first",
        "Taxa": "first",
        "Valor futuro": "first",
        "Valor presente": "sum"
    })

    # Passo 3: Reordenar as colunas para manter a estrutura original
    colunas_originais = ["Data", "Tipo", "Dias úteis",
                         "Taxa", "Valor futuro", "Valor presente", "Ativo"]
    df_agrupado = df_agrupado[colunas_originais]
    # Ordenar por Data e Ativo
    df_agrupado = df_agrupado.sort_values(["Data"])
    df_agrupado.rename(columns={'Valor presente': 'Fluxo descontado (R$)', 'Data': 'Data de pagamento',
                       'Dias úteis': 'Prazos (dias úteis)', 'Tipo': 'Dados do evento'}, inplace=True)
    df_agrupado['Expectativa de juros (%)'] = '-'
    df_agrupado['Juros projetados'] = '0'
    df_agrupado['Amortizações'] = '0'
    df_agrupado['Dias entre pagamentos'] = '0'
    df_agrupado.drop(columns=['Taxa', 'Valor futuro'], inplace=True)
    df_agrupado['Fluxo descontado (R$)'] = df_agrupado['Fluxo descontado (R$)'].apply(
        lambda x: str(x).replace('.', ','))
    resultado = pd.concat([resultado, df_agrupado], ignore_index=True)
    resultado.to_csv('Dados/deb_table_completa2.csv', index=False)
    print(f"Arquivo 'deb_table_completa2.csv' salvo com sucesso!")
