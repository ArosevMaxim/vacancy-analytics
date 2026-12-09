create publication vacancy_outbox_pub
for table ods.job_outbox
with (publish = 'insert');