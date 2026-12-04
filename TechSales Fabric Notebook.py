"""TechSales Demoimport für ein Microsoft-Fabric-Lakehouse mit Spark.

1. Im TechSales CRM unter „Daten & Schnittstellen“ Lakehouse-Daten als JSON exportieren.
2. In einem Demo-Lakehouse die Datei als Files/techsales/TechSales-Lakehouse.json ablegen.
3. Dieses Skript in einem Fabric-PySpark-Notebook mit dem Standard-Lakehouse ausführen.

Bronze bewahrt den Export auf. Silver enthält typisierte, verknüpfte Tabellen. Gold
enthält die Auswertungstabellen ohne Ansprechpartnerdaten. Power BI filtert auf
techsales_gold_publish, damit nur vollständig veröffentlichte Snapshots zählen.
Die Datei verändert ausschließlich Tabellen mit dem Präfix techsales_ in diesem Lakehouse.
"""

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from json import dumps, loads
from pathlib import Path
from uuid import UUID

EXPORT_PATH = Path('/lakehouse/default/Files/techsales/TechSales-Lakehouse.json')
SCHEMAS = {
    'companies': 'company_id string, name string, industry string, city string, interest string, owner string, assignee string, payment_flag string, demand_flag string, source string, is_customer boolean',
    'contacts': 'contact_id string, company_id string, first_name string, last_name string, job_title string, email string',
    'deals': 'deal_id string, company_id string, contact_id string, title string, assignee string, pipeline string, phase string, state string, close_date date, next_action string, amount_eur decimal(18,2), base_probability int, probability int, weighted_eur decimal(18,2)',
    'purchases': 'purchase_id string, company_id string, product string, purchase_date date, amount_eur decimal(18,2), reference string, invoice_status string',
    'activities': 'activity_id string, company_id string, deal_id string, kind string, activity_date date, source string',
    'acquisition': 'action_id string, company_id string, channel string, interest string, owner string, due_date date, status string',
}
IDENTIFIERS = dict(companies='company_id', contacts='contact_id', deals='deal_id', purchases='purchase_id', activities='activity_id', acquisition='action_id')
GOLD = {'companies': 'customers', 'deals': 'deals', 'purchases': 'purchases', 'activities': 'activities', 'acquisition': 'acquisition'}


def columns_for(schema):
    """Split the simple DDL while preserving the comma in a decimal declaration."""
    return [column.split(maxsplit=1) for column in schema.split(', ')]


def typed_value(value, kind):
    if value is None:
        return None
    if kind == 'date':
        return date.fromisoformat(value)
    if kind.startswith('decimal'):
        result = Decimal(str(value)).quantize(Decimal('0.01'))
        if not result.is_finite() or result < 0:
            raise ValueError(f'Ungültiger Betrag: {value}')
        return result
    if kind == 'int':
        if type(value) is not int or not 0 <= value <= 100:
            raise ValueError(f'Ungültiger Wahrscheinlichkeitswert: {value}')
        return value
    if kind == 'boolean':
        if type(value) is not bool:
            raise ValueError(f'Ungültiger Wahrheitswert: {value}')
        return value
    if kind == 'string' and not isinstance(value, str):
        raise ValueError(f'Textwert erwartet: {value}')
    return value


def prepare_snapshot(payload):
    """Check schema and relationships before writing any table."""
    if payload.get('schema') != 'techsales-lakehouse-1':
        raise ValueError('Bitte einen JSON-Export aus der Lakehouse-Ansicht des CRM verwenden.')
    export_id = str(UUID(payload['export_id']))
    exported_at = datetime.fromisoformat(payload['generated_at'].replace('Z', '+00:00'))
    if exported_at.tzinfo is None:
        raise ValueError('Dem Exportzeitpunkt fehlt die Zeitzone.')
    exported_at = exported_at.astimezone(timezone.utc).isoformat(timespec='milliseconds')
    tables = payload.get('tables', {})
    normalized = {}
    for table, schema in SCHEMAS.items():
        records = tables.get(table)
        if not isinstance(records, list):
            raise ValueError(f'Exporttabelle fehlt: {table}')
        fields = columns_for(schema)
        key = IDENTIFIERS[table]
        clean = []
        seen = set()
        for row in records:
            if not isinstance(row, dict) or any(name not in row for name, _ in fields):
                raise ValueError(f'Fehlende Spalten in {table}')
            row_id = row.get(key)
            if not isinstance(row_id, str) or not row_id or row_id in seen:
                raise ValueError(f'Ungültige oder doppelte ID in {table}: {row_id}')
            seen.add(row_id)
            try:
                clean.append({name: typed_value(row[name], kind) for name, kind in fields})
            except (TypeError, ValueError, InvalidOperation) as error:
                raise ValueError(f'Fehler in {table}, Datensatz {row_id}: {error}') from error
        normalized[table] = clean

    companies = {row['company_id'] for row in normalized['companies']}
    contacts = {row['contact_id']: row for row in normalized['contacts']}
    deals = {row['deal_id']: row for row in normalized['deals']}
    for label, rows in normalized.items():
        if label == 'companies':
            continue
        for row in rows:
            if label == 'acquisition' and row['company_id'] is None:
                continue
            if row['company_id'] not in companies:
                raise ValueError(f'Unbekannte Firma in {label}: {row[IDENTIFIERS[label]]}')
    for deal in deals.values():
        if deal['state'] not in {'open', 'won', 'lost'}:
            raise ValueError(f'Unbekannter Dealstatus: {deal["deal_id"]}')
        if deal['state'] == 'won' and (deal['probability'] != 100 or deal['weighted_eur'] != deal['amount_eur']):
            raise ValueError(f'Gewonnener Deal ist nicht zu 100 Prozent gewichtet: {deal["deal_id"]}')
        if deal['state'] == 'lost' and (deal['probability'] != 0 or deal['weighted_eur'] != 0):
            raise ValueError(f'Verlorener Deal muss aus der Prognose entfallen: {deal["deal_id"]}')
        if deal['contact_id'] and contacts.get(deal['contact_id'], {}).get('company_id') != deal['company_id']:
            raise ValueError(f'Deal und Ansprechpartner haben unterschiedliche Firmen: {deal["deal_id"]}')
    for activity in normalized['activities']:
        if activity['deal_id'] and deals.get(activity['deal_id'], {}).get('company_id') != activity['company_id']:
            raise ValueError(f'Aktivität und Deal haben unterschiedliche Firmen: {activity["activity_id"]}')
    return export_id, exported_at, normalized


def write_partition(spark, table_name, rows, schema, snapshot_id):
    frame = spark.createDataFrame(rows, schema=schema)
    writer = frame.write.format('delta')
    if spark.catalog.tableExists(table_name):
        writer.mode('overwrite').option('replaceWhere', f"snapshot_id = '{snapshot_id}'").saveAsTable(table_name)
    else:
        writer.mode('errorifexists').partitionBy('snapshot_id').saveAsTable(table_name)


def publish_snapshot(spark, path=EXPORT_PATH):
    raw = Path(path).read_text(encoding='utf-8-sig')
    payload = loads(raw)
    snapshot, exported_at, tables = prepare_snapshot(payload)
    checksum = sha256(raw.encode('utf-8')).hexdigest()
    marker = 'techsales_gold_publish'
    if spark.catalog.tableExists(marker):
        existing = spark.table(marker).where(f"snapshot_id = '{snapshot}'").select('source_sha256').take(1)
        if existing:
            if existing[0]['source_sha256'] != checksum:
                raise ValueError('Ein bereits veröffentlichter Export hat einen anderen Inhalt.')
            print(f'Export {snapshot} ist bereits veröffentlicht.')
            return

    write_partition(spark, 'techsales_bronze_ingest', [(snapshot, exported_at, checksum, raw)],
                    'snapshot_id string, exported_at string, source_sha256 string, payload_json string', snapshot)
    for name, records in tables.items():
        fields = columns_for(SCHEMAS[name])
        values = [tuple(row[col] for col, _ in fields) for row in records]
        write_partition(spark, f'techsales_silver_{name}', [(snapshot, *value) for value in values],
                        f'snapshot_id string, {SCHEMAS[name]}', snapshot)
        if name in GOLD:
            # Composite dimension key remains unique across multiple published snapshots.
            gold = [(snapshot, f'{snapshot}|{row["company_id"]}' if row['company_id'] else None, *value)
                    for row, value in zip(records, values, strict=True)]
            write_partition(spark, f'techsales_gold_{GOLD[name]}', gold,
                            f'snapshot_id string, company_key string, {SCHEMAS[name]}', snapshot)
    loaded_at = datetime.now(timezone.utc).isoformat(timespec='milliseconds')
    write_partition(spark, marker, [(snapshot, exported_at, checksum, loaded_at)],
                    'snapshot_id string, exported_at string, source_sha256 string, loaded_at string', snapshot)
    print(f'Veröffentlicht: {snapshot}')
    for name, records in tables.items():
        print(f'{name}: {len(records)} Datensätze')


# Fabric stellt spark bereit, wenn das Notebook mit einem Lakehouse verbunden ist.
if 'spark' in globals():
    publish_snapshot(spark)
