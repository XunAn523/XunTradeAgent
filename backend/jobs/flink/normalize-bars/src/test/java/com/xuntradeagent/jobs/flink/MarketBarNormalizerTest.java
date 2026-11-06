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
import static org.junit.jupiter.api.Assertions.*;

class MarketBarNormalizerTest {
    private static final ObjectMapper JSON=new ObjectMapper();
    private static final String TENANT="00000000-0000-0000-0000-000000000001";

    private MarketBarNormalizer.NormalizedBar bar(String tenant,String provider,String at,int revision,String close) throws Exception {
        ObjectNode envelope=JSON.createObjectNode();
        envelope.put("event_type","market.raw.normalized.v1"); envelope.put("event_id",UUID.randomUUID().toString());
        envelope.put("tenant_id",tenant);
        ObjectNode payload=envelope.putObject("payload"); payload.put("asset_class","EQUITY"); payload.put("ingestion_batch_id",UUID.randomUUID().toString());
        ObjectNode item=payload.putObject("bar"); item.put("instrument_id","EQUITY:CN.SSE:600519"); item.put("timeframe","1d");
        item.put("open_time",at); item.put("close_time",at.replace("01:30","07:00")); item.put("revision",revision); item.put("is_closed",true);
        item.put("open","10");item.put("high","11");item.put("low","9");item.put("close",close);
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
            assertThrows(IllegalStateException.class,()->state.processElement(new StreamRecord<>(bar(TENANT,"parquet_replay",one.openTime,1,"10.2"))));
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
}
