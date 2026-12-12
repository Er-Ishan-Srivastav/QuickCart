"""Emit each active order's 10-minute SLA breach once."""
import json,time
from datetime import datetime,timezone
from services.redis_client import get_redis
from services.events import event_envelope

def main():
    r=get_redis(); r.ping()
    while True:
        now=datetime.now(timezone.utc)
        for order_id in r.smembers("qc:orders:active"):
            raw=r.hget(f"qc:order:{order_id}","order_json")
            if not raw: continue
            order=json.loads(raw)
            if order.get("status") in {"delivered","cancelled"}: continue
            promised=order.get("promised_by")
            if not promised: continue
            try: overdue=now>datetime.fromisoformat(promised.replace("Z","+00:00"))
            except ValueError: continue
            if overdue and r.set(f"qc:sla-alerted:{order['order_id']}","1",nx=True,ex=86400):
                event=event_envelope("sla_breach",order["order_id"],{"order_id":order["order_id"],"store_id":order["selected_store_id"],"status":order["status"],"promised_by":promised})
                r.xadd("qc:outbox",{"topic":"quickcart_alerts","value":json.dumps(event,separators=(",",":"))})
                r.publish("qc:events",json.dumps({"type":"alert.created","event_time":event["event_time"],"data":event["payload"]}))
                r.incr("qc:metrics:sla_breaches")
        time.sleep(2)

if __name__=="__main__": main()
