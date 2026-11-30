"""Original metadata-driven reference engine; configuration is trusted admin input."""
import json
import re
import uuid
from datetime import date, timedelta

P = "SEDEX.CORE."
def ident(s):
    if not isinstance(s,str) or not re.fullmatch(r"[A-Z_][A-Z0-9_]*",s):
        raise ValueError("Invalid identifier")
    return s

def window(period, start, end, last=None):
    e = date.fromisoformat(end)
    if period == "FIXED": a = date.fromisoformat(start)
    elif period == "DAY": a = e-timedelta(days=1)
    elif period == "MONTH": a = (e.replace(day=1)-timedelta(days=1)).replace(day=1); e=e.replace(day=1)
    elif period == "LAST_RUN": a = last or date.fromisoformat(start)
    else: raise ValueError("Unknown period")
    if a >= e: raise ValueError("Empty window")
    return a,e

def sql(s,q,*args):
    return s.sql(q,params=list(args)).collect()

def scalar(s,q,*args):
    return sql(s,q,*args)[0][0]

def check(s, table, rule, count, previous, allow_empty):
    t=rule["type"]
    if t in ("EMPTY_CHECK","EMPTY_DELIVERY_CHECK"):
        return int(count==0 and not allow_empty)
    if t=="TREND_CHECK":
        return int(previous is not None and abs(count-previous)/max(previous,1)>float(rule["threshold"]))
    c=ident(rule["column"])
    if t=="DUPLICATE_CHECK":
        return scalar(s,f"SELECT COALESCE(SUM(N-1),0) FROM (SELECT COUNT(*) N FROM {table} GROUP BY {c} HAVING COUNT(*)>1)")
    args=[]
    if t=="NOT_NULL_CHECK": pred=f"{c} IS NULL"
    elif t=="NON_FEP_MEMBER_CHECK": pred=f"{c} = ?"; args=[rule.get("value","FEP")]
    elif t=="DELIMITER_CHECK": pred=f"CONTAINS(TO_VARCHAR({c}),?)"; args=[rule["delimiter"]]
    elif t=="CONSTANT_CHECK": pred=f"{c} IS DISTINCT FROM ?"; args=[rule["value"]]
    elif t in ("MISSING_VALUE_CHECK","DISTINCT_VALUE_CHECK"):
        vals=rule["values"]
        if not vals: raise ValueError("Empty values")
        marks=",".join("?" for _ in vals)
        if t=="MISSING_VALUE_CHECK":
            return sum(int(scalar(s,f"SELECT COUNT(*) FROM {table} WHERE {c}=?",v)==0) for v in vals)
        pred=f"{c} IS NULL OR {c} NOT IN ({marks})"; args=vals
    elif t=="LENGTH_CHECK": pred=f"LENGTH(TO_VARCHAR({c})) NOT BETWEEN ? AND ?"; args=[rule["min"],rule["max"]]
    elif t=="DATE_BOUNDARY_CHECK": pred=f"TRY_TO_DATE(TO_VARCHAR({c})) IS NULL OR TRY_TO_DATE(TO_VARCHAR({c})) NOT BETWEEN TO_DATE(?) AND TO_DATE(?)"; args=[rule["min"],rule["max"]]
    elif t=="AGE_LIMIT_CHECK": pred=f"TRY_TO_DATE(TO_VARCHAR({c})) IS NULL OR TRY_TO_DATE(TO_VARCHAR({c})) < DATEADD(year,-?,CURRENT_DATE()) OR TRY_TO_DATE(TO_VARCHAR({c}))>CURRENT_DATE()"; args=[int(rule["limit"])]
    elif t=="REGEX_PATTERN_CHECK": pred=f"NOT REGEXP_LIKE(TO_VARCHAR({c}),?)"; args=[rule["pattern"]]
    elif t=="AMOUNT_RANGE_CHECK": pred=f"TRY_TO_DECIMAL(TO_VARCHAR({c}),38,6) IS NULL OR TRY_TO_DECIMAL(TO_VARCHAR({c}),38,6) NOT BETWEEN ? AND ?"; args=[rule["min"],rule["max"]]
    else: raise ValueError("Unknown rule")
    return scalar(s,f"SELECT COUNT(*) FROM {table} WHERE {pred}",*args)

def main(session, code, mode, period, start, end, batch):
    s=session
    code=ident(code)
    if mode not in ("LOAD_ONLY","LOAD_EXPORT","EXPORT_ONLY"): raise ValueError("Invalid mode")
    cfg=sql(s,f"SELECT * FROM {P}CONFIG WHERE CODE=?",code)
    if len(cfg)!=1: raise ValueError("Expected exactly one config")
    c=cfg[0]
    source=".".join(ident(x) for x in c["SOURCE_VIEW"].split("."))
    cols=json.loads(c["COLUMNS"]) if isinstance(c["COLUMNS"],str) else c["COLUMNS"]
    fields=",".join(ident(x) for x in cols)
    rules=json.loads(c["RULES"]) if isinstance(c["RULES"],str) else c["RULES"]
    if c["DELIVERY"] not in ("FILE","TABLE","SNOWSHARE"): raise ValueError("Invalid delivery")
    if mode=="EXPORT_ONLY":
        batch=uuid.UUID(batch).hex
        rows=sql(s,f"SELECT STATUS FROM {P}RUNS WHERE BATCH=? AND CODE=?",batch,code)
        if len(rows)!=1 or rows[0][0] not in ("VALIDATED","DELIVERY_FAILED","DELIVERED"): raise ValueError("Batch not approved")
        if rows[0][0]=="DELIVERED": return batch
    else:
        batch=uuid.uuid4().hex
        last=scalar(s,f"SELECT MAX(END_DATE) FROM {P}RUNS WHERE CODE=? AND STATUS='DELIVERED'",code)
        a,e=window(period,start,end,last)
        sql(s,f"INSERT INTO {P}RUNS(BATCH,CODE,START_DATE,END_DATE,STATUS) VALUES(?,?,?,?,'RUNNING')",batch,code,a,e)
        table=P+"WORK_"+batch.upper()
        try:
            w=ident(c["WATERMARK"])
            sql(s,f"CREATE TRANSIENT TABLE {table} AS SELECT {fields} FROM {source} WHERE {w}>=? AND {w}<?",a,e)
            n=scalar(s,f"SELECT COUNT(*) FROM {table}")
            prev=scalar(s,f"SELECT M.ROW_COUNT FROM {P}METRICS M JOIN {P}RUNS R ON M.BATCH=R.BATCH WHERE R.CODE=? AND R.STATUS='DELIVERED' ORDER BY R.END_DATE DESC LIMIT 1",code) if last else None
            sql(s,f"INSERT INTO {P}METRICS(BATCH,ROW_COUNT) VALUES(?,?)",batch,n)
            passed=bool(n or c["ALLOW_EMPTY"])
            for rule in rules:
                failures=check(s,table,rule,n,prev,c["ALLOW_EMPTY"])
                ok=failures<=int(rule.get("max_failures",0))
                sql(s,f"INSERT INTO {P}QA_RESULTS VALUES(?,?,?,?)",batch,rule["type"],failures,ok)
                passed=passed and ok
            if not passed: raise ValueError("Quality gate failed")
            sql(s,f"INSERT INTO {P}SNAPSHOT(BATCH,CODE,PAYLOAD) SELECT ?,?,OBJECT_CONSTRUCT_KEEP_NULL(*) FROM {table}",batch,code)
            sql(s,f"UPDATE {P}RUNS SET STATUS='VALIDATED' WHERE BATCH=?",batch)
        except Exception as ex:
            sql(s,f"UPDATE {P}RUNS SET STATUS='FAILED',ERROR_TYPE=? WHERE BATCH=?",type(ex).__name__,batch)
            raise
        finally:
            sql(s,f"DROP TABLE IF EXISTS {table}")
    if mode=="LOAD_ONLY": return batch
    try:
        if c["DELIVERY"]=="FILE":
            path=f"@{P}OUTBOUND/{code}/{batch}/"
            projections=",".join(f"PAYLOAD:{ident(x)}::VARCHAR AS {ident(x)}" for x in cols)
            sql(s,f"COPY INTO {path}data.csv FROM (SELECT {projections} FROM {P}SNAPSHOT WHERE BATCH='{batch}' ORDER BY 1) FILE_FORMAT=(TYPE=CSV COMPRESSION=NONE FIELD_OPTIONALLY_ENCLOSED_BY='\"') HEADER=TRUE SINGLE=TRUE OVERWRITE=TRUE")
            sql(s,f"COPY INTO {path}manifest.json FROM (SELECT OBJECT_CONSTRUCT('batch',BATCH,'row_count',ROW_COUNT) FROM {P}METRICS WHERE BATCH='{batch}') FILE_FORMAT=(TYPE=JSON COMPRESSION=NONE) SINGLE=TRUE OVERWRITE=TRUE")
        sql(s,f"UPDATE {P}RUNS SET STATUS='DELIVERED',ERROR_TYPE=NULL WHERE BATCH=?",batch)
    except Exception as ex:
        sql(s,f"UPDATE {P}RUNS SET STATUS='DELIVERY_FAILED',ERROR_TYPE=? WHERE BATCH=?",type(ex).__name__,batch)
        raise
    return batch
