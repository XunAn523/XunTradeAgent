package com.xuntradeagent.jobs.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import java.util.UUID;
import java.util.HexFormat;
import java.util.Map;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraphHasherV2;
import static org.junit.jupiter.api.Assertions.*;

class MarketBarNormalizerTest {
    private static final ObjectMapper JSON=new ObjectMapper();
    private static final String TENANT="00000000-0000-0000-0000-000000000001";

    @Test void sourceAndCheckpointOperatorIdentitiesRemainPinned() {
        var environment=StreamExecutionEnvironment.getExecutionEnvironment();environment.setParallelism(1);
        MarketBarNormalizer.build(environment,ParameterTool.fromArgs(new String[]{}));
        var graph=environment.getStreamGraph();
        var hashes=new StreamGraphHasherV2().traverseStreamGraphAndGenerateHashes(graph);
        var expected=Map.of("Source: market.raw.normalized.source","cbc357ccb763df2852fee8c4fc7d55f2",
            "deduplicate-series-revisions-v2","358f7c1698d8f1d150c0de80c6f26ef2",
            "publish-market-bar-closed-v1: Writer","b8b3fcd71e6de6106d4dfc79b5f242da",
            "publish-market-bar-closed-v1: Committer","ff82e2e15040454bb46a44b2f9184b80");
        int found=0;
        for(var node:graph.getStreamNodes()) {
            if(expected.containsKey(node.getOperatorName())) {
                String effective=node.getUserHash()!=null?node.getUserHash():HexFormat.of().formatHex(hashes.get(node.getId()));
                assertEquals(expected.get(node.getOperatorName()),effective,node.getOperatorName());found++;
            }
        }
        assertEquals(4,found);
        var job=graph.getJobGraph();
        assertNotNull(job);
        for(String preserved:expected.values())assertTrue(java.util.stream.StreamSupport.stream(job.getVertices().spliterator(),false)
            .flatMap(vertex->vertex.getOperatorIDs().stream()).anyMatch(pair->pair.getGeneratedOperatorID().toHexString().equals(preserved)
                || pair.getUserDefinedOperatorID().map(id->id.toHexString().equals(preserved)).orElse(false)));
    }

    private MarketBarNormalizer.NormalizedBar bar(String tenant,String provider,String at,int revision,String close) throws Exception {
        ObjectNode envelope=JSON.createObjectNode();
        envelope.put("event_type","market.raw.normalized.v1"); envelope.put("event_id",UUID.randomUUID().toString());
        envelope.put("tenant_id",tenant);
        envelope.put("schema_version",1);envelope.put("occurred_at","2025-01-02T07:00:00Z");
        envelope.put("correlation_id",UUID.randomUUID().toString());envelope.put("dedup_key","controlled-raw-bar");
        ObjectNode payload=envelope.putObject("payload"); payload.put("asset_class","EQUITY"); payload.put("ingestion_batch_id",UUID.randomUUID().toString());
        ObjectNode item=payload.putObject("bar"); item.put("instrument_id","EQUITY:CN.SSE:600519"); item.put("timeframe","1d");
        item.put("open_time",at); item.put("close_time",at.replace("01:30","07:00")); item.put("revision",revision); item.put("is_closed",true);
        item.put("open","10");item.put("high","11");item.put("low","9");item.put("close",close);
        item.put("price_currency","CNY");item.put("price_basis","LAST");item.put("volume_unit","SHARE");item.put("quality_status","AVAILABLE");
        ObjectNode source=item.putObject("source");source.put("provider_id",provider);source.put("provider_schema_version","controlled");
        source.put("mapping_version","mapping-v1");source.put("transformer_version","canonical-v1");
        return MarketBarNormalizer.parse(JSON.writeValueAsString(envelope));
    }

    private KeyedOneInputStreamOperatorTestHarness<String,MarketBarNormalizer.NormalizedBar,MarketBarNormalizer.NormalizedBar> harness() throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(new MarketBarNormalizer.RevisionDeduplicator()),
                MarketBarNormalizer::seriesKey,Types.STRING);
    }

    @Test void adjacentBarsShareThePythonAndPostgresPartitionIdentity() throws Exception {
        var one=bar(TENANT,"control|测试 \"雪\"","2025-01-02T01:30:00+00:00",1,"10");
        var two=bar(TENANT,one.providerId,"2025-01-03T01:30:00+00:00",2,"11");
        String expected="market-series-v1:[\""+TENANT+"\",\"control|测试 \\\"雪\\\"\",\"EQUITY:CN.SSE:600519\",\"1d\"]";
        assertEquals(expected,MarketBarNormalizer.seriesKey(one));
        assertEquals(expected,MarketBarNormalizer.seriesKey(two));
        assertEquals(expected,MarketBarNormalizer.closedSeriesKey(MarketBarNormalizer.closedBarEnvelope(one)));
        assertNotEquals(JSON.readTree(MarketBarNormalizer.closedBarEnvelope(one)).path("dedup_key"),
                JSON.readTree(MarketBarNormalizer.closedBarEnvelope(two)).path("dedup_key"));
    }

    @Test void realKeyedStateSeparatesProvidersTenantsTimesAndRevisions() throws Exception {
        try(var state=harness()) {
            state.open();
            var one=bar(TENANT,"parquet_replay","2025-01-02T01:30:00Z",1,"10");
            state.processElement(new StreamRecord<>(one));state.processElement(new StreamRecord<>(one));
            state.processElement(new StreamRecord<>(bar(TENANT,"other-source",one.openTime,1,"10")));
            state.processElement(new StreamRecord<>(bar(UUID.randomUUID().toString(),"parquet_replay",one.openTime,1,"10")));
            state.processElement(new StreamRecord<>(bar(TENANT,"parquet_replay","2025-01-03T01:30:00Z",1,"10")));
            state.processElement(new StreamRecord<>(bar(TENANT,"parquet_replay",one.openTime,2,"10.1")));
            assertEquals(5,state.getOutput().size());
            state.processElement(new StreamRecord<>(bar(TENANT,"parquet_replay",one.openTime,1,"10.2")));
            assertEquals(5,state.getOutput().size());
            assertEquals(1,state.getSideOutput(CanonicalInput.REJECTED).size());
            assertEquals("REVISION_CONFLICT",JSON.readTree(state.getSideOutput(CanonicalInput.REJECTED).peek().getValue()).path("payload").path("reason_code").asText());
            state.processElement(new StreamRecord<>(one));assertEquals(5,state.getOutput().size());
        }
    }

    @Test void checkpointRestoreKeepsPriorRevisionHashesAndAcceptsTheNextSession() throws Exception {
        OperatorSubtaskState checkpoint;
        var one=bar(TENANT,"parquet_replay","2025-01-02T01:30:00Z",1,"10");
        try(var state=harness()) {
            state.open();state.processElement(new StreamRecord<>(one));checkpoint=state.snapshot(1,1);
        }
        try(var restored=harness()) {
            restored.initializeState(checkpoint);restored.open();restored.processElement(new StreamRecord<>(one));
            assertEquals(0,restored.getOutput().size());
            restored.processElement(new StreamRecord<>(bar(TENANT,"parquet_replay","2025-01-03T01:30:00Z",1,"10.1")));
            assertEquals(1,restored.getOutput().size());
        }
    }

    @Test void malformedBytesAndOversizeRecordsAreRetainedWithoutPoisoningLaterBars() throws Exception {
        try(var state=new OneInputStreamOperatorTestHarness<String,MarketBarNormalizer.NormalizedBar>(new ProcessOperator<>(new CanonicalInput.Parser()))) {
            state.open();var schema=new CanonicalInput.WireSchema();
            byte[] invalid=new byte[]{(byte)0xff,(byte)0xfe};
            for(byte[] input:new byte[][]{"{".getBytes(StandardCharsets.UTF_8),invalid,null,new byte[CanonicalInput.MAX_BYTES+1]})
                state.processElement(new StreamRecord<>(schema.deserialize(input)));
            assertEquals(4,state.getSideOutput(CanonicalInput.REJECTED).size());
            var rows=state.getSideOutput(CanonicalInput.REJECTED).stream().map(StreamRecord::getValue).toList();
            JsonNodeForTest.assertProof(rows.get(1),invalid,"INVALID_UTF8");
            var oversize=JSON.readTree(rows.get(3)).path("payload");
            assertFalse(oversize.path("input_retained").asBoolean());assertTrue(oversize.path("input_base64").isNull());
            assertTrue(rows.get(3).length()<2000);
            var valid=bar(TENANT,"parquet_replay","2025-01-02T01:30:00Z",1,"10");
            byte[] original=Base64.getDecoder().decode(JSON.readTree(valid.inputEvidence).path("input_base64").asText());
            state.processElement(new StreamRecord<>(schema.deserialize(original)));
            assertEquals(1,state.getOutput().size());
        }
    }

    @Test void unrepresentableStorageValuesAndInvalidOhlcAreRejectedBeforeProjection() throws Exception {
        var valid=bar(TENANT,"parquet_replay","2025-01-02T01:30:00Z",1,"10");
        var raw=JSON.readTree(Base64.getDecoder().decode(JSON.readTree(valid.inputEvidence).path("input_base64").asText()));
        for(String[] change:new String[][]{{"close","NaN"},{"high","8"},{"open","100000000000000"},{"open","1e2147483647"},{"close","0.00000000001"},{"price_currency","USDT"},{"open_time","2025-01-02T01:30:00.000001Z"}}) {
            var changed=raw.deepCopy();((ObjectNode)changed.path("payload").path("bar")).put(change[0],change[1]);
            assertThrows(IllegalArgumentException.class,()->MarketBarNormalizer.parse(changed.toString()));
        }
        var changed=raw.deepCopy();((ObjectNode)changed.path("payload").path("bar")).putNull("volume");
        assertNotNull(MarketBarNormalizer.parse(changed.toString()));
    }

    @Test void downstreamCollectorFailureMustRemainAJobFailure() throws Exception {
        var valid=bar(TENANT,"parquet_replay","2025-01-02T01:30:00Z",1,"10");
        var parser=new CanonicalInput.Parser();
        var rejected=new java.util.concurrent.atomic.AtomicInteger();
        var context=parser.new Context() {
            @Override public Long timestamp(){return null;}
            @Override public org.apache.flink.streaming.api.TimerService timerService(){return null;}
            @Override public <X> void output(org.apache.flink.util.OutputTag<X> tag,X value){rejected.incrementAndGet();}
        };
        var collector=new org.apache.flink.util.Collector<MarketBarNormalizer.NormalizedBar>() {
            @Override public void collect(MarketBarNormalizer.NormalizedBar value){throw new IllegalStateException("controlled projection failure");}
            @Override public void close(){}
        };
        assertThrows(IllegalStateException.class,()->parser.processElement(CanonicalInput.PREFIX+valid.inputEvidence,context,collector));
        assertEquals(0,rejected.get());
    }

    @Test void duplicateFieldsTrailingTokensAndOverflowingVersionsAreInvalid() throws Exception {
        var valid=bar(TENANT,"parquet_replay","2025-01-02T01:30:00Z",1,"10");
        String raw=new String(Base64.getDecoder().decode(JSON.readTree(valid.inputEvidence).path("input_base64").asText()),StandardCharsets.UTF_8);
        for(String invalid:new String[]{raw+" {}",raw.replace("\"schema_version\":1","\"schema_version\":4294967297"),
                raw.replace("\"schema_version\":1","\"schema_version\":1,\"schema_version\":1")})
            assertThrows(Exception.class,()->MarketBarNormalizer.parse(invalid));
    }

    private static class JsonNodeForTest {
        static void assertProof(String event,byte[] bytes,String reason) throws Exception {
            var value=JSON.readTree(event);var payload=value.path("payload");
            assertEquals("market.raw.rejected.v1",value.path("event_type").asText());
            assertEquals(reason,payload.path("reason_code").asText());assertEquals(CanonicalInput.hash(bytes),payload.path("input_sha256").asText());
            assertArrayEquals(bytes,Base64.getDecoder().decode(payload.path("input_base64").asText()));
        }
    }
}
