from aws_cdk import CfnOutput, Duration, RemovalPolicy, Stack
from aws_cdk import aws_apigatewayv2 as apigw
from aws_cdk import aws_athena as athena
from aws_cdk import aws_budgets as budgets
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_event_sources as sources
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sqs as sqs
from aws_cdk.aws_apigatewayv2_authorizers import HttpIamAuthorizer
from aws_cdk.aws_apigatewayv2_integrations import HttpLambdaIntegration
from constructs import Construct

AUDIT_COLUMNS = [
    ("run", "string"), ("step", "int"), ("state", "string"), ("agent", "string"), ("tenant", "string"),
    ("tool", "string"), ("cost_micros", "bigint"), ("started_at", "bigint"), ("ended_at", "bigint"), ("error", "string"),
]


class LeaseGateStack(Stack):
    def __init__(self, scope: Construct, cid: str, *, bundle_dir: str, **kw):
        super().__init__(scope, cid, **kw)
        ctx = self.node.try_get_context

        table = dynamodb.Table(
            self, "Table",
            partition_key=dynamodb.Attribute(name="pk", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="sk", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            # Only COMPLETED steps and breaker windows carry `ttl`. Never point TTL at a lease's
            # expires_at (it would delete money) or at unresolved steps (an ambiguous call would run again).
            time_to_live_attribute="ttl",
            stream=dynamodb.StreamViewType.NEW_IMAGE,
            removal_policy=RemovalPolicy.DESTROY,
        )

        bucket = s3.Bucket(
            self, "Audit",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            lifecycle_rules=[
                s3.LifecycleRule(prefix="athena-results/", expiration=Duration.days(7)),
                s3.LifecycleRule(prefix="audit/", expiration=Duration.days(365)),
            ],
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        code = lambda_.Code.from_asset(bundle_dir)

        def fn(name, handler, memory=256, timeout=10, **env):
            return lambda_.Function(
                self, name,
                runtime=lambda_.Runtime.PYTHON_3_12,
                architecture=lambda_.Architecture.ARM_64,
                code=code, handler=handler, memory_size=memory, timeout=Duration.seconds(timeout),
                environment={"TABLE_NAME": table.table_name, **env},
                log_group=logs.LogGroup(self, f"{name}Logs", retention=logs.RetentionDays.ONE_WEEK,
                                        removal_policy=RemovalPolicy.DESTROY),
            )

        mock = fn("MockMcp", "mock_mcp.handler.handler", memory=128)
        # Side-effect counters for chaos checks, and nothing else: a tool server must not touch budgets or journals.
        mock.add_to_role_policy(iam.PolicyStatement(
            actions=["dynamodb:UpdateItem"], resources=[table.table_arn],
            conditions={"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["MOCKFX"]}},
        ))

        gateway = fn("Gateway", "leasegate.handler.handler", memory=int(ctx("gatewayMemory") or 512),
                     MOCK_FUNCTION_NAME=mock.function_name, EXPECTED_ACCOUNT_ID=self.account)
        # Item-level actions only: no Scan, no BatchWrite. TransactWriteItems is authorized per item action.
        table.grant(gateway, "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem",
                    "dynamodb:DeleteItem", "dynamodb:ConditionCheckItem")
        mock.grant_invoke(gateway)

        writer = fn("AuditWriter", "audit.writer.handler", memory=128, timeout=30, AUDIT_BUCKET=bucket.bucket_name)
        bucket.grant_put(writer, "audit/*")
        # Batches that still fail after retries land here instead of vanishing from the audit trail.
        audit_dlq = sqs.Queue(self, "AuditDlq", retention_period=Duration.days(14), enforce_ssl=True)
        writer.add_event_source(sources.DynamoEventSource(
            table,
            starting_position=lambda_.StartingPosition.LATEST,
            batch_size=100,
            max_batching_window=Duration.seconds(30),
            retry_attempts=3,
            bisect_batch_on_error=True,
            on_failure=sources.SqsDlq(audit_dlq),
            # Finished steps only: IN_FLIGHT claims would wake the writer just to be dropped.
            filters=[lambda_.FilterCriteria.filter({"dynamodb": {"NewImage": {
                "sk": {"S": lambda_.FilterRule.begins_with("STEP#")},
                "state": {"S": lambda_.FilterRule.or_("COMPLETED", "UNKNOWN")}}}})],
        ))

        reclaimer = fn("Reclaim", "audit.reclaim.handler", memory=128, timeout=120)
        table.grant(reclaimer, "dynamodb:Scan", "dynamodb:GetItem", "dynamodb:UpdateItem")
        events.Rule(self, "ReclaimSweep", schedule=events.Schedule.rate(Duration.hours(6)),
                    targets=[targets.LambdaFunction(reclaimer)])

        # --- API: POST /mcp, IAM (SigV4) auth, throttled ---
        api = apigw.HttpApi(self, "Api", api_name="leasegate")
        api.add_routes(path="/mcp", methods=[apigw.HttpMethod.POST],
                       integration=HttpLambdaIntegration("GatewayIntegration", gateway),
                       authorizer=HttpIamAuthorizer())
        stage = api.default_stage.node.default_child
        stage.default_route_settings = apigw.CfnStage.RouteSettingsProperty(
            throttling_rate_limit=int(ctx("throttleRate") or 50),
            throttling_burst_limit=int(ctx("throttleBurst") or 100),
        )

        # Agent identities: gateway.json maps these role names to agent names and tenants.
        roles = {}
        for role_name in ("LeaseGateDemoAgent", "LeaseGateBenchAgent"):
            role = iam.Role(self, role_name, role_name=role_name, assumed_by=iam.AccountRootPrincipal(),
                            max_session_duration=Duration.hours(1))
            role.add_to_policy(iam.PolicyStatement(actions=["execute-api:Invoke"],
                                                   resources=[api.arn_for_execute_api("POST", "/mcp")]))
            roles[role_name] = role

        # --- Athena over the audit log: no crawler, partition projection on dt ---
        audit_db = glue.CfnDatabase(self, "AuditDb", catalog_id=self.account, database_input={"name": "leasegate"})
        location = f"s3://{bucket.bucket_name}/audit/steps/"
        steps_table = glue.CfnTable(
            self, "StepsTable", catalog_id=self.account, database_name="leasegate",
            table_input=glue.CfnTable.TableInputProperty(
                name="steps",
                table_type="EXTERNAL_TABLE",
                partition_keys=[glue.CfnTable.ColumnProperty(name="dt", type="string")],
                parameters={
                    "projection.enabled": "true",
                    "projection.dt.type": "date",
                    "projection.dt.format": "yyyy-MM-dd",
                    "projection.dt.range": "2026-01-01,NOW",
                    "projection.dt.interval": "1",
                    "projection.dt.interval.unit": "DAYS",
                    "storage.location.template": location + "dt=${dt}/",
                },
                storage_descriptor=glue.CfnTable.StorageDescriptorProperty(
                    location=location,
                    columns=[glue.CfnTable.ColumnProperty(name=n, type=t) for n, t in AUDIT_COLUMNS],
                    input_format="org.apache.hadoop.mapred.TextInputFormat",
                    output_format="org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    serde_info=glue.CfnTable.SerdeInfoProperty(
                        serialization_library="org.openx.data.jsonserde.JsonSerDe"),
                ),
            ),
        )
        steps_table.add_resource_dependency(audit_db)
        athena.CfnWorkGroup(
            self, "Workgroup", name="leasegate", recursive_delete_option=True,
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                enforce_work_group_configuration=True,
                bytes_scanned_cutoff_per_query=1024 ** 3,  # 1 GB: a runaway query costs at most ~$0.005
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{bucket.bucket_name}/athena-results/"),
            ),
        )

        # --- Cost alarm: $25/month budget, emails at $5, $15, $25 actual spend ---
        email = ctx("alertEmail")
        if email:
            budgets.CfnBudget(
                self, "Budget",
                budget=budgets.CfnBudget.BudgetDataProperty(
                    budget_type="COST", time_unit="MONTHLY",
                    budget_limit=budgets.CfnBudget.SpendProperty(amount=25, unit="USD")),
                notifications_with_subscribers=[
                    budgets.CfnBudget.NotificationWithSubscribersProperty(
                        notification=budgets.CfnBudget.NotificationProperty(
                            comparison_operator="GREATER_THAN", notification_type="ACTUAL",
                            threshold=pct, threshold_type="PERCENTAGE"),
                        subscribers=[budgets.CfnBudget.SubscriberProperty(subscription_type="EMAIL", address=email)])
                    for pct in (20, 60, 100)
                ],
            )

        CfnOutput(self, "ApiUrl", value=f"{api.api_endpoint}/mcp")
        CfnOutput(self, "TableName", value=table.table_name)
        CfnOutput(self, "AuditBucket", value=bucket.bucket_name)
        for name, role in roles.items():
            CfnOutput(self, f"{name}Arn", value=role.role_arn)
