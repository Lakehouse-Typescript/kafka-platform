import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ApiMessageType;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.protocol.types.Schema;
import org.apache.kafka.common.protocol.types.Struct;
import org.apache.kafka.common.protocol.types.TaggedFields;
import org.apache.kafka.common.protocol.types.Type;
import org.apache.kafka.common.record.internal.MemoryRecords;

/** Generates populated message bodies with Kafka's own 4.4.0 schemas and serializers. */
public final class Kafka44SchemaVectors {
    private static int apiKey;
    private static int apiVersion;
    private static boolean request;

    private static Object sample(Type type, String name, int depth) {
        if (depth > 24) throw new IllegalArgumentException("Schema nesting is too deep");
        if (type instanceof Schema schema) return struct(schema, depth + 1);
        if (type instanceof TaggedFields tags) {
            Map<Integer, Object> values = new TreeMap<>();
            for (var entry : tags.fields().entrySet()) {
                values.put(entry.getKey(), sample(entry.getValue().type, entry.getValue().name, depth + 1));
            }
            return values;
        }
        if (type.arrayElementType().isPresent()) {
            return new Object[] {sample(type.arrayElementType().get(), name, depth + 1)};
        }
        if (type == Type.BOOLEAN) return true;
        if (name.equals("acks") || name.equals("replica_id") || name.equals("replica_epoch")) {
            if (type == Type.INT16) return (short) -1;
            if (type == Type.INT32) return -1;
            if (type == Type.INT64) return -1L;
        }
        if (name.equals("security_protocol") || name.equals("error_code")) {
            if (type == Type.INT16) return (short) 0;
            if (type == Type.INT32) return 0;
        }
        // Share state accepts delivery state zero.
        if (name.equals("delivery_state") && type == Type.INT8) return (byte) 0;
        if (type == Type.INT8) return (byte) 1;
        if (type == Type.INT16) return (short) 1;
        if (type == Type.UINT16) return 7;
        if (type == Type.INT32 || type == Type.VARINT) return 7;
        if (type == Type.UNSIGNED_INT32 || type == Type.INT64 || type == Type.VARLONG) return 7L;
        if (type == Type.FLOAT64) return 1.25d;
        // Metadata v10 and v11 look up topics by name.
        if (type == Type.UUID && apiKey == 3 && request && apiVersion < 12 && name.equals("topic_id")) {
            return Uuid.ZERO_UUID;
        }
        if (type == Type.UUID) return new Uuid(0x0101010101010101L, 0x0101010101010101L);
        if (type == Type.STRING || type == Type.COMPACT_STRING ||
            type == Type.NULLABLE_STRING || type == Type.COMPACT_NULLABLE_STRING) {
            if (name.contains("principal_type")) return "User";
            if (name.contains("principal_name")) return "alice";
            if (name.contains("host")) return "localhost";
            return name.replace('_', '-');
        }
        if (type == Type.BYTES || type == Type.COMPACT_BYTES ||
            type == Type.NULLABLE_BYTES || type == Type.COMPACT_NULLABLE_BYTES) {
            return ByteBuffer.wrap(new byte[] {1, 2, 3});
        }
        if (type == Type.RECORDS || type == Type.COMPACT_RECORDS ||
            type == Type.NULLABLE_RECORDS || type == Type.COMPACT_NULLABLE_RECORDS) {
            return MemoryRecords.EMPTY;
        }
        throw new IllegalArgumentException("Unsupported schema type " + type);
    }

    private static Struct struct(Schema schema, int depth) {
        Struct result = new Struct(schema);
        for (var field : schema.fields()) {
            result.set(field, sample(field.def.type, field.def.name, depth));
        }
        return result;
    }

    private static void emit(ApiMessageType type, int version, boolean isRequest) {
        apiKey = type.apiKey();
        apiVersion = version;
        request = isRequest;
        Schema[] schemas = request ? type.requestSchemas() : type.responseSchemas();
        if (version >= schemas.length || schemas[version] == null) return;
        Struct value = struct(schemas[version], 0);
        ByteBuffer bytes = ByteBuffer.allocate(value.sizeOf());
        value.writeTo(bytes);
        bytes.flip();
        ApiMessage message = request ? type.newRequest() : type.newResponse();
        message.read(new ByteBufferAccessor(bytes), (short) version);
        if (bytes.hasRemaining()) throw new IllegalStateException("Unconsumed bytes for " + type.name);
        byte[] canonical = MessageUtil.toVersionPrefixedBytes((short) version, message);
        System.out.println(apiKey + "\t" + version + "\t" + (request ? "request" : "response") +
            "\t" + HexFormat.of().formatHex(canonical, 2, canonical.length));
    }

    public static void main(String[] args) {
        for (ApiMessageType type : ApiMessageType.values()) {
            for (int version = type.lowestSupportedVersion(); version <= type.highestSupportedVersion(true); version++) {
                emit(type, version, true);
                emit(type, version, false);
            }
        }
    }
}
