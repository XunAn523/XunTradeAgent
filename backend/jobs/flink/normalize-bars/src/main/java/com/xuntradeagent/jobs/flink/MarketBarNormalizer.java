package com.xuntradeagent.jobs.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.CustomSinkOperatorUidHashes;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.io.OutputStream;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.math.BigDecimal;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Owns the durable raw-bar -> ClickHouse / closed-bar-event boundary.
 *
 * Input messages have already been transformed into the canonical v1 DTO by
 * Data Hub.  This job rejects malformed messages and conflicting rewrites of
 * the same revision, keeps its revision state in Flink checkpoints and emits
 * closed-bar events with a stable source event id for idempotent projections.
 */
public final class MarketBarNormalizer {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
    private static final DateTimeFormatter CLICKHOUSE_TIME = DateTimeFormatter
            .ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    private MarketBarNormalizer() { }

    public static void main(String[] args) throws Exception {
        ParameterTool parameters = ParameterTool.fromArgs(args);
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        build(environment, parameters);
        environment.execute("xuntradeagent-market-bar-normalizer-v1");
    }

    static void build(StreamExecutionEnvironment environment, ParameterTool parameters) {
        String bootstrap = parameters.get("bootstrap-servers", "kafka:19092");
        String clickHouse = parameters.get("clickhouse-http-url", "http://clickhouse:8123");
        String clickHouseUser = parameters.get("clickhouse-user", "xuntradeagent");
        String clickHousePassword = parameters.get("clickhouse-password", "xuntradeagent_dev_only");
        String groupId = parameters.get("group-id", "xuntrade-flink-normalize-bars-v2");

        long checkpointInterval=parameters.getLong("checkpoint-interval-ms",30_000L);
        if(checkpointInterval<200 || checkpointInterval>300_000)throw new IllegalArgumentException("checkpoint interval must be 200..300000 ms");
        environment.enableCheckpointing(checkpointInterval, CheckpointingMode.EXACTLY_ONCE);
        environment.getCheckpointConfig().setMinPauseBetweenCheckpoints(Math.min(5_000L,checkpointInterval/2));
        if(parameters.getBoolean("retain-checkpoints",false))
            environment.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics("market.raw.normalized.v1")
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new CanonicalInput.WireSchema())
                .build();

        SingleOutputStreamOperator<NormalizedBar> parsed = environment
                .fromSource(source, WatermarkStrategy.noWatermarks(), "market.raw.normalized.source")
                .process(new CanonicalInput.Parser())
                .returns(TypeInformation.of(NormalizedBar.class))
                .name("validate-canonical-market-bar-v1");
        SingleOutputStreamOperator<NormalizedBar> accepted = parsed
                // Forming observations remain in the gateway cache. They cannot
                // become immutable closed facts under an unchanged revision.
                .filter(bar -> bar.closed)
                .keyBy(MarketBarNormalizer::seriesKey)
                .process(new RevisionDeduplicator())
                .uid("series-revision-dedup-v2")
                .name("deduplicate-series-revisions-v2");

        accepted.addSink(new ClickHouseBarSink(clickHouse, clickHouseUser, clickHousePassword))
                .name("append-clickhouse-bar-revision");

        KafkaSink<String> closedBarSink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                        .setTopic("market.bar.closed.v1")
                        .setKeySerializationSchema(envelope -> closedSeriesKey(envelope).getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        accepted
                .map(MarketBarNormalizer::closedBarEnvelope)
                .returns(Types.STRING)
                // These are the original v2 generated IDs, captured before adding
                // rejection branches. Keep Kafka writer/committer state restorable.
                .sinkTo(closedBarSink,CustomSinkOperatorUidHashes.builder()
                    .setWriterUidHash("b8b3fcd71e6de6106d4dfc79b5f242da")
                    .setCommitterUidHash("ff82e2e15040454bb46a44b2f9184b80").build())
                .name("publish-market-bar-closed-v1");

        KafkaSink<String> rejectedSink=KafkaSink.<String>builder().setBootstrapServers(bootstrap)
            .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder().setTopic("market.raw.rejected.v1")
                .setKeySerializationSchema(value -> {
                    try{return CanonicalInput.JSON.readTree(value).path("dedup_key").asText().getBytes(StandardCharsets.UTF_8);}
                    catch(Exception invalid){throw new IllegalStateException("invalid internal rejection envelope",invalid);}
                }).setValueSerializationSchema(new SimpleStringSchema()).build())
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
        parsed.getSideOutput(CanonicalInput.REJECTED).union(accepted.getSideOutput(CanonicalInput.REJECTED))
            .sinkTo(rejectedSink).uid("normalizer-rejections-v1").name("publish-market-raw-rejected-v1");

    }

    static NormalizedBar parse(String serializedEnvelope) throws Exception {
        JsonNode envelope = JSON.readTree(serializedEnvelope);
        CanonicalInput.validate(envelope);
        if (!"market.raw.normalized.v1".equals(envelope.path("event_type").asText())) {
            throw new IllegalArgumentException("unexpected input event type");
        }
        JsonNode payload = envelope.path("payload");
        JsonNode bar = payload.path("bar");
        requireText(payload, "asset_class");
        requireText(payload, "ingestion_batch_id");
        requireText(bar, "instrument_id");
        requireText(bar, "timeframe");
        requireText(bar, "open_time");
        requireText(bar, "close_time");
        requireText(bar, "open"); requireText(bar, "high"); requireText(bar, "low"); requireText(bar, "close");
        if (bar.path("revision").asInt(0) < 1 || !bar.path("is_closed").isBoolean()) {
            throw new IllegalArgumentException("invalid canonical bar revision or closed flag");
        }
        JsonNode source = bar.path("source");
        requireText(source, "provider_id"); requireText(source, "provider_schema_version");
        requireText(source, "mapping_version"); requireText(source, "transformer_version");
        NormalizedBar normalized=new NormalizedBar(
                requireText(envelope, "event_id"),
                requireText(envelope, "tenant_id"),
                requireText(payload, "asset_class"),
                requireText(source, "provider_id"),
                requireText(bar, "instrument_id"), requireText(bar, "timeframe"),
                requireText(bar, "open_time"), requireText(bar, "close_time"), bar.path("revision").asInt(),
                bar.path("is_closed").asBoolean(), JSON.writeValueAsString(bar)
        );
        normalized.inputEvidence=CanonicalInput.evidence(serializedEnvelope.getBytes(StandardCharsets.UTF_8));
        return normalized;
    }

    private static String requireText(JsonNode node, String field) {
        String value = node.path(field).asText();
        if (value.isBlank()) throw new IllegalArgumentException("missing " + field);
        return value;
    }

    static String seriesKey(NormalizedBar normalized) {
        return seriesKey(normalized.tenantId,normalized.providerId,normalized.instrumentId,normalized.timeframe);
    }

    private static String seriesKey(String tenant, String provider, String instrument, String timeframe) {
        try {
            return "market-series-v1:"+JSON.writeValueAsString(new String[]{UUID.fromString(tenant).toString(),provider,instrument,timeframe});
        } catch (Exception invalid) {
            throw new IllegalArgumentException("invalid market series identity",invalid);
        }
    }

    static String closedSeriesKey(String envelope) {
        try {
            JsonNode value=JSON.readTree(envelope);
            JsonNode payload=value.path("payload");
            return seriesKey(requireText(value,"tenant_id"),requireText(payload,"provider_id"),
                    requireText(payload,"instrument_id"),requireText(payload,"timeframe"));
        } catch (Exception invalid) {
            throw new IllegalArgumentException("invalid closed event scope",invalid);
        }
    }

    static String closedBarEnvelope(NormalizedBar normalized) throws Exception {
        JsonNode bar = JSON.readTree(normalized.barJson);
        JsonNode source = bar.path("source");
        String dedup = seriesKey(normalized) + ":" + normalized.openTime + ":" + normalized.revision;
        String escapedDedup = JSON.writeValueAsString(dedup);
        return "{" +
                "\"event_id\":\"" + uuidV7() + "\"," +
                "\"event_type\":\"market.bar.closed.v1\"," +
                "\"schema_version\":1," +
                "\"occurred_at\":\"" + Instant.now() + "\"," +
                "\"correlation_id\":\"" + uuidV7() + "\"," +
                "\"causation_id\":\"" + normalized.eventId + "\"," +
                "\"dedup_key\":" + escapedDedup + "," +
                "\"tenant_id\":\"" + normalized.tenantId + "\"," +
                "\"payload\":{" +
                "\"instrument_id\":" + JSON.writeValueAsString(normalized.instrumentId) + "," +
                "\"timeframe\":" + JSON.writeValueAsString(normalized.timeframe) + "," +
                "\"open_time\":" + JSON.writeValueAsString(normalized.openTime) + "," +
                "\"revision\":" + normalized.revision + "," +
                "\"provider_id\":" + JSON.writeValueAsString(source.path("provider_id").asText()) +
                "}}";
    }

    private static String sha256(String value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String clickHouseTime(String value) {
        return CLICKHOUSE_TIME.format(Instant.parse(value));
    }

    // RFC 9562 UUIDv7 layout: 48 bits of Unix milliseconds, version 7, random tail.
    static UUID uuidV7() {
        long epochMillis = System.currentTimeMillis();
        long high = (epochMillis << 16) | 0x7000L | ThreadLocalRandom.current().nextLong(0x1000L);
        long low = ThreadLocalRandom.current().nextLong();
        low = (low & 0x3fff_ffff_ffff_ffffL) | 0x8000_0000_0000_0000L;
        return new UUID(high, low);
    }

    public static final class NormalizedBar {
        public String eventId; public String tenantId; public String assetClass; public String providerId; public String instrumentId;
        public String timeframe; public String openTime; public String closeTime; public int revision;
        public boolean closed; public String barJson;
        public String inputEvidence;
        public NormalizedBar() { }
        public NormalizedBar(String eventId, String tenantId, String assetClass, String providerId, String instrumentId, String timeframe,
                             String openTime, String closeTime, int revision, boolean closed, String barJson) {
            this.eventId = eventId; this.tenantId = tenantId; this.assetClass = assetClass;
            this.providerId = providerId; this.instrumentId = instrumentId; this.timeframe = timeframe; this.openTime = openTime;
            this.closeTime = closeTime; this.revision = revision; this.closed = closed; this.barJson = barJson;
        }
    }

    public static final class RevisionDeduplicator extends KeyedProcessFunction<String, NormalizedBar, NormalizedBar> {
        private transient MapState<String, String> seenRevisions;
        @Override public void open(org.apache.flink.configuration.Configuration parameters) {
            seenRevisions = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("series-canonical-revision-sha256-v2", Types.STRING, Types.STRING));
        }
        @Override public void processElement(NormalizedBar bar, Context context, Collector<NormalizedBar> out) throws Exception {
            String hash = sha256(bar.barJson);
            String identity=bar.openTime+"|"+bar.revision;
            String previous = seenRevisions.get(identity);
            if (previous == null) {
                seenRevisions.put(identity, hash);
                out.collect(bar);
            } else if (!previous.equals(hash)) {
                context.output(CanonicalInput.REJECTED,CanonicalInput.rejection(bar.inputEvidence,"REVISION_CONFLICT",bar));
            }
            // Equal revision + hash is an idempotent Kafka replay and is ignored.
        }
    }

    public static final class ClickHouseBarSink extends RichSinkFunction<NormalizedBar> {
        private final String endpoint;
        private final String user;
        private final String password;
        public ClickHouseBarSink(String endpoint, String user, String password) {
            this.endpoint = endpoint.replaceAll("/+$", ""); this.user = user; this.password = password;
        }
        @Override public void invoke(NormalizedBar normalized, Context context) throws Exception {
            JsonNode bar = JSON.readTree(normalized.barJson);
            JsonNode source = bar.path("source");
            var row = JSON.createObjectNode();
            row.put("event_id", normalized.eventId); row.put("schema_version", 1); row.put("tenant_id", normalized.tenantId);
            row.put("provider_id", source.path("provider_id").asText()); row.put("provider_schema_version", source.path("provider_schema_version").asText());
            row.put("mapping_version", source.path("mapping_version").asText()); row.put("transformer_version", source.path("transformer_version").asText());
            row.put("instrument_id", normalized.instrumentId); row.put("asset_class", normalized.assetClass); row.put("timeframe", normalized.timeframe);
            row.put("open_time", clickHouseTime(normalized.openTime)); row.put("close_time", clickHouseTime(normalized.closeTime)); row.put("revision", normalized.revision);
            // JSONEachRow must receive JSON numbers for Decimal columns.  Sending
            // quoted numeric strings made an earlier ClickHouse projection accept
            // a small subset of records as zero during replay.
            row.put("open", decimal(bar, "open")); row.put("high", decimal(bar, "high"));
            row.put("low", decimal(bar, "low")); row.put("close", decimal(bar, "close"));
            if (!bar.hasNonNull("volume")) row.putNull("volume"); else row.put("volume", decimal(bar, "volume"));
            if (!bar.hasNonNull("turnover")) row.putNull("turnover"); else row.put("turnover", decimal(bar, "turnover"));
            row.put("price_currency", bar.path("price_currency").asText()); row.put("price_basis", bar.path("price_basis").asText());
            row.put("volume_unit", bar.path("volume_unit").asText()); row.put("is_closed", normalized.closed ? 1 : 0);
            row.put("quality_status", bar.path("quality_status").asText()); row.put("source_hash", sha256(normalized.barJson)); row.put("ingested_at", CLICKHOUSE_TIME.format(Instant.now()));
            String query = "INSERT INTO market_data.canonical_bar_revisions_v1 FORMAT JSONEachRow";
            URI uri = URI.create(endpoint + "/?query=" + URLEncoder.encode(query, StandardCharsets.UTF_8));
            HttpURLConnection connection = (HttpURLConnection) uri.toURL().openConnection();
            connection.setRequestMethod("POST"); connection.setDoOutput(true); connection.setConnectTimeout(5_000); connection.setReadTimeout(10_000);
            connection.setRequestProperty("Content-Type", "application/json");
            String credentials = java.util.Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
            connection.setRequestProperty("Authorization", "Basic " + credentials);
            try {
                try (OutputStream output = connection.getOutputStream()) {
                    output.write(JSON.writeValueAsBytes(row)); output.write('\n');
                }
                int status = connection.getResponseCode();
                if (status < 200 || status >= 300) {
                    try (InputStream error = connection.getErrorStream()) {if(error!=null)error.readNBytes(512);}
                    throw new IllegalStateException("ClickHouse returned HTTP " + status);
                }
            } finally {connection.disconnect();}
        }

        private static BigDecimal decimal(JsonNode row, String field) {
            return new BigDecimal(requireText(row, field)).stripTrailingZeros().setScale(10,java.math.RoundingMode.UNNECESSARY);
        }
    }
}
