"""Native dlt pipeline; credentials are supplied privately over stdin."""
import argparse
import json
import os
import sys
from pathlib import Path
import dlt
from sources.synthetic_observations import observations
parser=argparse.ArgumentParser();parser.add_argument('--batch',type=int,required=True);parser.add_argument('--artifacts',type=Path,required=True);args=parser.parse_args()
credentials=json.load(sys.stdin)
pipeline=dlt.pipeline(pipeline_name='conformance_tabular_synthetic_observations',destination='postgres',dataset_name='raw',pipelines_dir=os.environ['DLT_PIPELINES_DIR'])
info=pipeline.run(observations(args.batch),credentials=credentials)
info.raise_on_failed_jobs()
args.artifacts.mkdir(parents=True,exist_ok=True)
(args.artifacts/'load_info.json').write_text(json.dumps(info.asdict(),default=str))
(args.artifacts/'cursor.json').write_text(json.dumps({'pipeline_name':pipeline.pipeline_name,'batch':args.batch,'last_value':pipeline.state.get('sources',{}),'load_ids':info.loads_ids},default=str))
print(json.dumps({'pipeline_name':pipeline.pipeline_name,'load_ids':info.loads_ids,'batch':args.batch}))
