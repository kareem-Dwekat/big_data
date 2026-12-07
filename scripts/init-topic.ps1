param([string]$BootstrapServers, [string]$Topic)
. "$PSScriptRoot\common.ps1"
if (-not $BootstrapServers) { $BootstrapServers = if ($env:KAFKA_BOOTSTRAP_SERVERS) { $env:KAFKA_BOOTSTRAP_SERVERS } else { '127.0.0.1:9092' } }
if (-not $Topic) { $Topic = if ($env:KAFKA_TOPIC) { $env:KAFKA_TOPIC } else { 'air_quality_raw' } }
Invoke-KafkaTool 'org.apache.kafka.tools.TopicCommand' @('--bootstrap-server', $BootstrapServers, '--create', '--if-not-exists', '--topic', $Topic, '--partitions', '3', '--replication-factor', '1', '--config', 'cleanup.policy=delete', '--config', 'retention.ms=604800000', '--config', 'min.insync.replicas=1')
Invoke-KafkaTool 'org.apache.kafka.tools.TopicCommand' @('--bootstrap-server', $BootstrapServers, '--describe', '--topic', $Topic)
