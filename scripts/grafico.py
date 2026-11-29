"""Gera o gráfico da escala automática (SVG, sem bibliotecas externas).

Lê docs/evidencias/08_amostras_autoscaling.csv (hora, workers_rodando, tasks_queued, tasks_running),
amostrado a cada ~5 s durante o pico, e desenha workers e tasks (queued + running) no tempo.

uso (na raiz do projeto): python3 scripts/grafico.py
"""
import csv
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
ENTRADA = RAIZ / "docs/evidencias/08_amostras_autoscaling.csv"
SAIDA = RAIZ / "docs/evidencias/08_grafico_autoscaling.svg"

linhas = list(csv.DictReader(ENTRADA.open()))
horas = [l["hora"] for l in linhas]
workers = [int(l["workers_rodando"]) for l in linhas]
tasks = [int(l["tasks_queued"]) + int(l["tasks_running"]) for l in linhas]
rodando = [int(l["tasks_running"]) for l in linhas]

L, A, ME, MD, MT, MB = 900, 380, 60, 30, 40, 70
largura, altura = L - ME - MD, A - MT - MB
y_max = max(16, max(tasks) + 1)


def x(i):
    return ME + largura * i / (len(linhas) - 1)


def y(v):
    return MT + altura * (1 - v / y_max)


def linha(valores, cor, degrau=False):
    pontos = []
    for i, v in enumerate(valores):
        if degrau and i:
            pontos.append(f"{x(i):.1f},{y(valores[i - 1]):.1f}")
        pontos.append(f"{x(i):.1f},{y(v):.1f}")
    return f'<polyline fill="none" stroke="{cor}" stroke-width="2.5" points="{" ".join(pontos)}"/>'


svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{L}" height="{A}" font-family="sans-serif" font-size="12">',
       f'<rect width="{L}" height="{A}" fill="white"/>']
for v in range(0, y_max + 1, 2):
    svg.append(f'<line x1="{ME}" x2="{L - MD}" y1="{y(v):.1f}" y2="{y(v):.1f}" stroke="#e5e5e5"/>')
    svg.append(f'<text x="{ME - 8}" y="{y(v) + 4:.1f}" text-anchor="end" fill="#555">{v}</text>')
for i, h in enumerate(horas):
    if i % 3 == 0:
        svg.append(f'<text x="{x(i):.1f}" y="{A - MB + 18}" text-anchor="middle" fill="#555">{h}</text>')
svg.append(f'<line x1="{ME}" x2="{L - MD}" y1="{y(5):.1f}" y2="{y(5):.1f}" stroke="#d62728" stroke-dasharray="5,4"/>')
svg.append(f'<text x="{L - MD}" y="{y(5) - 6:.1f}" text-anchor="end" fill="#d62728">máximo: 5 workers</text>')
svg.append(linha(tasks, "#8c8c8c"))
svg.append(linha(rodando, "#2ca02c"))
svg.append(linha(workers, "#1f77b4", degrau=True))
# Leitura com 0 workers: o "docker compose ps" falhou enquanto o Docker removia containers
# (o worker que sobrou estava de pé o tempo todo). O dado bruto fica no CSV; aqui só é sinalizado.
for i, w in enumerate(workers):
    if w == 0:
        svg.append(f'<text x="{x(i):.1f}" y="{y(0) - 8:.1f}" text-anchor="middle" fill="#d62728" font-size="11">'
                   f'falha de leitura*</text>')
legenda = [("#1f77b4", "workers rodando"), ("#8c8c8c", "tasks queued + running"), ("#2ca02c", "tasks running")]
for n, (cor, texto) in enumerate(legenda):
    lx = ME + n * 230
    svg.append(f'<rect x="{lx}" y="{A - 28}" width="14" height="4" fill="{cor}"/>')
    svg.append(f'<text x="{lx + 20}" y="{A - 22}" fill="#333">{texto}</text>')
svg.append(f'<text x="{ME}" y="{MT - 14}" font-size="14" fill="#222">Escala automática no pico (5 execuções simultâneas, 20 s por captura)</text>')
svg.append("</svg>")
SAIDA.write_text("\n".join(svg), encoding="utf-8")
print("gráfico gravado em", SAIDA)
