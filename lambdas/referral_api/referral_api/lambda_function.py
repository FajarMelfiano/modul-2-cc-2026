import os, json, logging
import boto3
from botocore.exceptions import ClientError
from decimal import Decimal
log = logging.getLogger(__name__)
log.setLevel(logging.INFO)
def response(code, body):
    return {'statusCode': code, 'headers': {'Content-Type':'application/json', 'Access-Control-Allow-Origin':os.environ['ALLOWED_ORIGIN'], 'Vary':'Origin', 'Access-Control-Allow-Methods':'GET,POST,OPTIONS', 'Access-Control-Allow-Headers':'Content-Type'}, 'body':json.dumps(body, default=lambda x: int(x) if isinstance(x, Decimal) else str(x))}
def body(event):
    value=json.loads(event.get('body') or '{}')
    if not isinstance(value,dict): raise ValueError('Expected JSON object')
    return value
def table(): return boto3.resource('dynamodb').Table(os.environ['REFERRAL_TABLE'])
def read(rid): return table().get_item(Key={'referral_id':rid},ConsistentRead=True).get('Item')

from datetime import datetime, timezone
import time, uuid
from boto3.dynamodb.conditions import Key
STATUSES={'PENDING','QUEUED','APPROVED','REJECTED'}
def lambda_handler(event, context):
    try:
        method=event.get('httpMethod'); resource=event.get('resource'); rid=(event.get('pathParameters') or {}).get('id')
        if resource=='/health' and method=='GET': return response(200,{'status':'healthy'})
        if resource=='/referrals' and method=='POST':
            data=body(event); fields=['patient_name','origin_clinic','destination','department','priority']
            if any(not isinstance(data.get(k),str) or not data[k].strip() or len(data[k])>120 for k in fields): raise ValueError('All fields are required (1-120 characters)')
            if data['priority'] not in {'NORMAL','HIGH'}: raise ValueError('Invalid priority')
            rid=str(uuid.uuid4()); item={k:data[k].strip() for k in fields}; item.update(referral_id=rid,status='PENDING',created_at=datetime.now(timezone.utc).isoformat(),expires_at=int(time.time())+90*86400)
            table().put_item(Item=item,ConditionExpression='attribute_not_exists(referral_id)'); return response(201,item)
        if resource=='/referrals' and method=='GET':
            status=(event.get('queryStringParameters') or {}).get('status'); items=[]
            if status and status not in STATUSES: raise ValueError('Invalid status')
            args={'IndexName':'StatusIndex','KeyConditionExpression':Key('status').eq(status),'ScanIndexForward':False} if status else {}
            db=table(); operation=db.query if status else db.scan
            while True:
                page=operation(**args); items.extend(page.get('Items',[]))
                if not page.get('LastEvaluatedKey'): break
                args['ExclusiveStartKey']=page['LastEvaluatedKey']
            return response(200,{'items':sorted(items,key=lambda x:x['created_at'],reverse=True)})
        if resource=='/referrals/{id}' and method=='GET':
            item=read(rid); return response(200,item) if item else response(404,{'error':'Referral not found'})
        if resource=='/referrals/{id}/submit' and method=='POST':
            item=read(rid)
            if not item: return response(404,{'error':'Referral not found'})
            if item['status'] not in {'PENDING','QUEUED'}: return response(409,{'error':'Referral already processed'})
            key=item.get('document_key')
            if not key: return response(400,{'error':'Request an upload first'})
            try: boto3.client('s3').head_object(Bucket=os.environ['DOCUMENT_BUCKET'],Key=key)
            except ClientError as e:
                if e.response['Error']['Code'] in ('404','NoSuchKey','NotFound'): return response(400,{'error':'Upload document first'})
                raise
            table().update_item(Key={'referral_id':rid},UpdateExpression='SET #s=:q',ConditionExpression='#s IN (:p,:q)',ExpressionAttributeNames={'#s':'status'},ExpressionAttributeValues={':q':'QUEUED',':p':'PENDING'})
            # Retrying submit while QUEUED is allowed if sending failed. Worker tolerates duplicates.
            boto3.client('sqs').send_message(QueueUrl=os.environ['QUEUE_URL'],MessageBody=json.dumps({'referral_id':rid}))
            return response(202,{'referral_id':rid,'status':'QUEUED'})
        return response(404,{'error':'Route not found'})
    except (ValueError,TypeError,KeyError) as e: return response(400,{'error':str(e)})
    except ClientError as e:
        if e.response['Error']['Code']=='ConditionalCheckFailedException': return response(409,{'error':'Referral state changed'})
        log.exception('AWS request failed'); return response(500,{'error':'Service request failed'})
