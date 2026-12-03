FROM public.ecr.aws/lambda/python:3.14

COPY requirements.txt ${LAMBDA_TASK_ROOT}/
RUN pip install --no-cache-dir -r ${LAMBDA_TASK_ROOT}/requirements.txt

COPY http_client.py filters.py data.py extract.py normalize.py handlers.py utils.py ${LAMBDA_TASK_ROOT}/

CMD ["handlers.discover_handler"]