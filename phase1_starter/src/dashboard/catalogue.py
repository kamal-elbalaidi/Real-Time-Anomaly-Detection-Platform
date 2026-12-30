"""Regenerate the offline French catalogue with python src/dashboard/catalogue.py."""
import re
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = Path(__file__).with_name("web") / "catalogue.html"
TABLES = {
    "sensor_measurements": ("Mesures", "Une ligne par station et par instant. Spark nettoie les événements Kafka. AirScope lit ces mesures et le module ML les utilise pour préparer les jeux de données."),
    "anomalies": ("Anomalies", "Spark conserve ici les mesures dont detected_anomaly vaut 1. Retrouvez la mesure complète dans sensor_measurements avec sensor_id et timestamp."),
    "aggregated_metrics": ("Par minute", "Spark Streaming regroupe les mesures par station et par fenêtre d’une minute. Les statistiques décrivent les mesures de cette fenêtre."),
    "daily_metrics": ("Par jour", "Airflow lance le traitement Spark sur sensor_measurements. Les statistiques portent sur une journée UTC par station et peuvent être recalculées pour une date passée."),
}
FIELDS = {
    "sensor_id": ("Identifiant de la station, par exemple CAP_001", "—"),
    "timestamp": ("Instant de la mesure avec fuseau horaire", "UTC"),
    "latitude": ("Latitude de la station, de −90 à 90", "°"),
    "longitude": ("Longitude de la station, de −180 à 180", "°"),
    "pm2_5": ("Particules fines PM2,5", "µg/m³"),
    "pm10": ("Particules PM10", "µg/m³"),
    "no2": ("Dioxyde d’azote (NO₂)", "µg/m³"),
    "o3": ("Ozone (O₃)", "µg/m³"),
    "temperature": ("Température de l’air", "°C"),
    "humidity": ("Humidité relative", "%"),
    "status": ("État transmis par le simulateur", "—"),
    "is_anomaly": ("Anomalie injectée par le simulateur (1 oui, 0 non)", "—"),
    "anomaly_type": ("Nature de l’anomalie simulée", "—"),
    "detected_anomaly": ("Résultat des règles Spark (1 anomalie, 0 normale), cible du modèle ML", "—"),
    "window_start": ("Début inclus de la fenêtre", "UTC"),
    "window_end": ("Fin exclue de la fenêtre", "UTC"),
    "batch_date": ("Date des mesures agrégées", "UTC"),
    "total_readings": ("Nombre de mesures sur la période", "mesures"),
    "total_anomalies": ("Somme des indicateurs detected_anomaly sur la période", "anomalies"),
}


def describe(name):
    prefix, _, field = name.partition("_")
    operation = {"avg": "Moyenne", "max": "Maximum", "min": "Minimum"}.get(prefix)
    if not operation:
        return FIELDS[name]
    label, unit = FIELDS[field]
    return f"{operation} · {label}", unit


def build():
    sql = (ROOT / "postgres/init.sql").read_text(encoding="utf-8")
    tables = re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)\s*\((.*?)\);", sql, re.S)
    if not tables:
        raise ValueError("Schéma introuvable")
    sections = []
    for table, body in tables:
        title, detail = TABLES[table]
        rows = []
        keys = re.search(r"PRIMARY KEY\s*\((.*?)\)", body)[1].split(", ")
        for line in body.splitlines():
            line = line.strip().rstrip(",")
            if not line or line.startswith(("PRIMARY KEY", "--")):
                continue
            name, sql_type = line.split(maxsplit=1)
            label, unit = describe(name)
            required = name in keys or sql_type.endswith(" NOT NULL")
            sql_type = sql_type.removesuffix(" NOT NULL")
            role = "Clé primaire" if name in keys else ("Obligatoire" if required else "Facultatif")
            rows.append(f"<tr><th scope='row'><code>{name}</code></th><td>{label}</td>"
                        f"<td>{unit}</td><td>{escape(sql_type)}</td><td>{role}</td></tr>")
        sections.append(f"""<section data-title="{title}" id="{table}">
<h2>{title} <code>{table}</code></h2><p>{detail}</p>
<div class="scroll"><table><thead><tr><th>Champ</th><th>Définition</th><th>Unité</th>
<th>Type PostgreSQL</th><th>Contrainte SQL</th></tr></thead>
<tbody>{chr(10).join(rows)}</tbody></table></div></section>""")
    template = Path(__file__).with_name("catalogue.template").read_text(encoding="utf-8")
    return template.replace("<!-- tables -->", "\n".join(sections))


if __name__ == "__main__":
    OUTPUT.write_text(build(), encoding="utf-8")
