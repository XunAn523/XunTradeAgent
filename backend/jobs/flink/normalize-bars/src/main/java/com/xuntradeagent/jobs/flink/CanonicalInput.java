package com.xuntradeagent.jobs.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;

/** Bounded wire evidence and data-only rejection; downstream failures still fail the job. */
final class CanonicalInput {
    static final ObjectMapper JSON=new ObjectMapper();
    static final int MAX_BYTES=256*1024;
    static final String PREFIX="\u0000xuntrade-wire-v1:";
    static final OutputTag<String> REJECTED=new OutputTag<String>("canonical-input-rejections-v1"){};
    static final Set<String> TIMEFRAMES=Set.of("1m","5m","15m","30m","1h","4h","1d","1month");
    static final Set<String> ASSETS=Set.of("EQUITY","FUND","INDEX","BOND","FUTURE","OPTION","CRYPTO","FX_SPOT","FX_FORWARD","CFD","COMMODITY");

    static String hash(byte[] bytes) {
        try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));}
        catch(Exception impossible){throw new IllegalStateException(impossible);}
    }

    static String evidence(byte[] bytes) {
        var value=JSON.createObjectNode();
        value.put("tombstone",bytes==null);value.put("input_bytes",bytes==null?0:bytes.length);
        value.put("input_sha256",hash(bytes==null?new byte[0]:bytes));
        boolean retained=bytes!=null && bytes.length<=MAX_BYTES;
        value.put("input_retained",retained);
        if(retained)value.put("input_base64",Base64.getEncoder().encodeToString(bytes));else value.putNull("input_base64");
        return value.toString();
    }

    public static final class WireSchema extends SimpleStringSchema {
        @Override public String deserialize(byte[] bytes){return PREFIX+evidence(bytes);}
    }

    static final class Rejected extends IllegalArgumentException {
        final String reason;
        Rejected(String reason){super(reason);this.reason=reason;}
    }

    public static final class Parser extends ProcessFunction<String,MarketBarNormalizer.NormalizedBar> {
        @Override public void processElement(String wire,Context context,Collector<MarketBarNormalizer.NormalizedBar> out) throws Exception {
            String proof=wire.startsWith(PREFIX)?wire.substring(PREFIX.length()):evidence(wire.getBytes(StandardCharsets.UTF_8));
            MarketBarNormalizer.NormalizedBar parsed;
            try {
                JsonNode input=JSON.readTree(proof);
                if(input.path("tombstone").asBoolean())throw new Rejected("TOMBSTONE");
                if(!input.path("input_retained").asBoolean())throw new Rejected("INPUT_TOO_LARGE");
                byte[] bytes=Base64.getDecoder().decode(input.path("input_base64").asText());
                String text;
                try{text=StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();}
                catch(java.nio.charset.CharacterCodingException invalid){throw new Rejected("INVALID_UTF8");}
                parsed=MarketBarNormalizer.parse(text);parsed.inputEvidence=proof;
            } catch(Exception invalid) {
                String reason=invalid instanceof Rejected rejected?rejected.reason:"INVALID_EVENT";
                context.output(REJECTED,rejection(proof,reason,null));return;
            }
            // Never classify a ClickHouse/Kafka/state/collector failure as invalid input.
            out.collect(parsed);
        }
    }

    static String rejection(String proof,String reason,MarketBarNormalizer.NormalizedBar bar) throws Exception {
        JsonNode input=JSON.readTree(proof);
        ObjectNode event=JSON.createObjectNode();
        event.put("event_id",MarketBarNormalizer.uuidV7().toString());event.put("event_type","market.raw.rejected.v1");
        event.put("schema_version",1);event.put("occurred_at",Instant.now().toString());
        event.put("correlation_id",MarketBarNormalizer.uuidV7().toString());
        event.put("dedup_key","normalizer-rejection-v1:"+reason+":"+input.path("input_sha256").asText());
        if(bar!=null){event.put("tenant_id",bar.tenantId);event.put("causation_id",bar.eventId);}
        ObjectNode payload=event.putObject("payload");payload.put("reason_code",reason);
        payload.put("input_encoding","BASE64_RAW");payload.put("source_topic","market.raw.normalized.v1");
        for(String field:new String[]{"input_bytes","input_sha256","input_retained","input_base64"})payload.set(field,input.get(field));
        return event.toString();
    }

    static void validate(JsonNode envelope) {
        fields(envelope,Set.of("event_id","event_type","schema_version","occurred_at","correlation_id","causation_id","dedup_key","tenant_id","payload"));
        if(!envelope.path("schema_version").isIntegralNumber() || !envelope.path("schema_version").canConvertToInt()
            || envelope.path("schema_version").asInt()!=1)throw new Rejected("INVALID_EVENT");
        uuid(envelope,"event_id");uuid(envelope,"tenant_id");uuid(envelope,"correlation_id");
        if(envelope.hasNonNull("causation_id"))uuid(envelope,"causation_id");
        Instant.parse(text(envelope,"occurred_at"));text(envelope,"dedup_key");
        JsonNode payload=envelope.path("payload"),bar=payload.path("bar"),source=bar.path("source");
        fields(payload,Set.of("ingestion_batch_id","asset_class","bar"));uuid(payload,"ingestion_batch_id");
        if(!ASSETS.contains(text(payload,"asset_class")))throw new Rejected("INVALID_EVENT");
        fields(bar,Set.of("instrument_id","timeframe","open_time","close_time","open","high","low","close","volume","turnover",
            "price_currency","price_basis","volume_unit","is_closed","revision","quality_status","derived_from_timeframe","source"));
        fields(source,Set.of("provider_id","provider_schema_version","mapping_version","transformer_version"));
        for(String name:new String[]{"provider_id","provider_schema_version","mapping_version","transformer_version"})text(source,name);
        text(bar,"instrument_id");text(bar,"price_basis");text(bar,"volume_unit");
        if(!TIMEFRAMES.contains(text(bar,"timeframe")) || (bar.hasNonNull("derived_from_timeframe") && !TIMEFRAMES.contains(text(bar,"derived_from_timeframe"))))throw new Rejected("INVALID_EVENT");
        if(!Set.of("AVAILABLE","PRELIMINARY","STALE").contains(text(bar,"quality_status")))throw new Rejected("INVALID_EVENT");
        if(!bar.path("revision").isIntegralNumber() || !bar.path("revision").canConvertToInt() || bar.path("revision").asInt()<1 || !bar.path("is_closed").isBoolean())throw new Rejected("INVALID_EVENT");
        Instant open=Instant.parse(text(bar,"open_time")),close=Instant.parse(text(bar,"close_time"));
        if(!close.isAfter(open))throw new Rejected("INVALID_EVENT");
        for(Instant time:new Instant[]{open,close})
            if(time.getNano()%1_000_000!=0 || time.isBefore(Instant.parse("1900-01-01T00:00:00Z")) || !time.isBefore(Instant.parse("2300-01-01T00:00:00Z")))throw new Rejected("UNSUPPORTED_STORAGE_VALUE");
        if(!text(bar,"price_currency").matches("[A-Z]{3}"))throw new Rejected("UNSUPPORTED_STORAGE_VALUE");
        BigDecimal o=decimal(bar,"open",24),h=decimal(bar,"high",24),l=decimal(bar,"low",24),c=decimal(bar,"close",24);
        if(h.compareTo(o.max(c))<0 || l.compareTo(o.min(c))>0 || h.compareTo(l)<0)throw new Rejected("INVALID_EVENT");
        for(String name:new String[]{"volume","turnover"})if(bar.hasNonNull(name)) {
            BigDecimal value=decimal(bar,name,28);
            if(name.equals("volume") && value.signum()<0)throw new Rejected("INVALID_EVENT");
        }
    }

    static BigDecimal decimal(JsonNode node,String name,int precision) {
        BigDecimal value=new BigDecimal(text(node,name));BigDecimal compact=value.stripTrailingZeros();
        if(compact.scale()>10 || (long)compact.precision()-compact.scale()>precision-10)throw new Rejected("UNSUPPORTED_STORAGE_VALUE");
        return value;
    }

    static String text(JsonNode node,String name) {
        JsonNode field=node.path(name);
        if(!field.isTextual())throw new Rejected("INVALID_EVENT");
        String value=field.asText();
        if(value.isBlank() || value.length()>512 || !StandardCharsets.UTF_8.newEncoder().canEncode(value)
            || value.chars().anyMatch(Character::isISOControl))throw new Rejected("INVALID_EVENT");
        return value;
    }

    static void uuid(JsonNode node,String name) {
        String value=text(node,name);
        if(!value.matches("[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}"))throw new Rejected("INVALID_EVENT");
        UUID.fromString(value);
    }

    static void fields(JsonNode node,Set<String> allowed) {
        if(!node.isObject())throw new Rejected("INVALID_EVENT");
        node.fieldNames().forEachRemaining(name->{if(!allowed.contains(name))throw new Rejected("INVALID_EVENT");});
    }
}
