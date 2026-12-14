"""Only deterministic records used to demonstrate native dlt cursor + merge."""
import dlt

@dlt.resource(name='observations',primary_key='id',write_disposition='merge')
def observations(batch, cursor=dlt.sources.incremental('sequence',initial_value=0)):
    for sequence in range(1,batch*3+1):
        yield {'id':sequence,'sequence':sequence,'value':sequence*10}
