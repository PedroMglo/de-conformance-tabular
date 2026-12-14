"""Native dlt pipeline; credentials are supplied privately over stdin."""
import argparse
import json
import logging
import os
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
import dlt
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import Dataset, Job, Run, RunEvent
from openlineage.client.facet_v2 import parent_run
from openlineage.client.naming.dataset import Postgres
from openlineage.client.run import RunState as EventType
from sources.synthetic_observations import observations
parser=argparse.ArgumentParser();parser.add_argument('--batch',type=int,required=True);parser.add_argument('--artifacts',type=Path,required=True);args=parser.parse_args()
credentials=json.load(sys.stdin)
pipeline=dlt.pipeline(pipeline_name='conformance_tabular_synthetic_observations',destination='postgres',dataset_name='raw',pipelines_dir=os.environ['DLT_PIPELINES_DIR'])
client=OpenLineageClient()
parent=json.loads(os.environ['OPENLINEAGE_CONTEXT'])['parent']
run=Run(runId=str(uuid.uuid4()),facets={'parent':parent_run.ParentRunFacet(
    run=parent_run.Run(runId=parent['run']['runId']),
    job=parent_run.Job(namespace=parent['job']['namespace'],name=parent['job']['name']))})
job=Job(namespace=os.environ['OPENLINEAGE_NAMESPACE'],name=pipeline.pipeline_name)
source=Dataset(namespace='synthetic://conformance-tabular/'+os.environ['SYNTHETIC_ENVIRONMENT'],name='observations')
def emit(state,outputs):
    try:
        client.emit(RunEvent(eventType=state,eventTime=datetime.now(UTC).isoformat(),
            run=run,job=job,inputs=[source],outputs=outputs))
    except Exception:
        logging.error('Ingestion lineage unavailable; native load artifacts and file transport retained')
emit(EventType.START,[])
try:
    info=pipeline.run(observations(args.batch),credentials=credentials)
    info.raise_on_failed_jobs()
except Exception:
    emit(EventType.FAIL,[])
    raise
args.artifacts.mkdir(parents=True,exist_ok=True)
(args.artifacts/'load_info.json').write_text(json.dumps(info.asdict(),default=str))
(args.artifacts/'cursor.json').write_text(json.dumps({'pipeline_name':pipeline.pipeline_name,'batch':args.batch,'last_value':pipeline.state.get('sources',{}),'load_ids':info.loads_ids},default=str))
outputs=[]
if info.loads_ids:
    for table in pipeline.default_schema.data_tables():
        naming=Postgres(host=credentials['host'],port=str(credentials['port']),
            database=credentials['database'],schema=pipeline.dataset_name,table=table['name'])
        outputs.append(Dataset(namespace=naming.get_namespace(),name=naming.get_name()))
emit(EventType.COMPLETE,outputs)
print(json.dumps({'pipeline_name':pipeline.pipeline_name,'load_ids':info.loads_ids,'batch':args.batch}))
