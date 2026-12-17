import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.StringValue;
import com.google.protobuf.Value;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;

public class SchemaInterop {
  public static class Order {
    public String id;
    public long quantity;
    public Order() {}
    public Order(String id, long quantity) { this.id = id; this.quantity = quantity; }
  }
  static void check(boolean ok, String message) {
    if (!ok) throw new IllegalStateException(message);
  }
  static int id(byte[] data) {
    check(data.length > 5 && data[0] == 0, "Invalid framing");
    return ByteBuffer.wrap(data, 1, 4).getInt();
  }
  static DynamicMessage referencedMessage() throws Exception {
    var field = DescriptorProtos.FieldDescriptorProto.newBuilder().setName("name").setNumber(1)
      .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
      .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL);
    var sharedProto = DescriptorProtos.FileDescriptorProto.newBuilder().setName("shared.proto").setPackage("example")
      .setSyntax("proto3").addMessageType(DescriptorProtos.DescriptorProto.newBuilder().setName("Shared").addField(field));
    var sharedFile = Descriptors.FileDescriptor.buildFrom(sharedProto.build(), new Descriptors.FileDescriptor[0]);
    var sharedType = sharedFile.findMessageTypeByName("Shared");
    var shared = DynamicMessage.newBuilder(sharedType).setField(sharedType.findFieldByName("name"), "shared-value").build();
    var rootField = DescriptorProtos.FieldDescriptorProto.newBuilder().setName("shared").setNumber(1)
      .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE).setTypeName(".example.Shared")
      .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL);
    var rootProto = DescriptorProtos.FileDescriptorProto.newBuilder().setName("orders.proto").setPackage("example")
      .setSyntax("proto3").addDependency("shared.proto")
      .addMessageType(DescriptorProtos.DescriptorProto.newBuilder().setName("Order").addField(rootField));
    var rootFile = Descriptors.FileDescriptor.buildFrom(rootProto.build(), new Descriptors.FileDescriptor[] { sharedFile });
    var rootType = rootFile.findMessageTypeByName("Order");
    return DynamicMessage.newBuilder(rootType).setField(rootType.findFieldByName("shared"), shared).build();
  }
  public static void main(String[] args) throws Exception {
    Map<String, Object> config = Map.of("schema.registry.url", args[0]);
    try (KafkaAvroSerializer writer = new KafkaAvroSerializer();
         KafkaAvroDeserializer reader = new KafkaAvroDeserializer()) {
      writer.configure(config, false); reader.configure(config, false);
      Schema schema = new Schema.Parser().parse("""
        {"type":"record","name":"Order","namespace":"example","fields":[
          {"name":"id","type":"string"},
          {"name":"quantity","type":"long","default":9223372036854775807}
        ]}
        """);
      GenericRecord record = new GenericData.Record(schema);
      record.put("id", "order-1"); record.put("quantity", Long.MAX_VALUE);
      byte[] bytes = writer.serialize("avro-orders", record);
      GenericRecord result = (GenericRecord) reader.deserialize("avro-orders", bytes);
      check(result.get("id").toString().equals("order-1") && result.get("quantity").equals(Long.MAX_VALUE), "Avro mismatch");
      System.out.println("Avro schema " + id(bytes) + " passed");
    }
    try (KafkaAvroSerializer writer = new KafkaAvroSerializer();
         KafkaAvroDeserializer reader = new KafkaAvroDeserializer()) {
      writer.configure(Map.of("schema.registry.url", args[0], "auto.register.schemas", false), false);
      reader.configure(config, false);
      Schema schema = new Schema.Parser().parse("""
        {"type":"record","name":"OrderWithDetail","namespace":"example","fields":[
          {"name":"detail","type":{"type":"record","name":"Detail","namespace":"example",
            "fields":[{"name":"id","type":"string"}]}}
        ]}
        """);
      GenericRecord detail = new GenericData.Record(schema.getField("detail").schema());
      detail.put("id", "detail-1");
      GenericRecord order = new GenericData.Record(schema);
      order.put("detail", detail);
      byte[] bytes = writer.serialize("avro-reference", order);
      GenericRecord result = (GenericRecord) reader.deserialize("avro-reference", bytes);
      check(((GenericRecord) result.get("detail")).get("id").toString().equals("detail-1"), "Avro reference mismatch");
      System.out.println("Avro reference schema " + id(bytes) + " passed");
    }
    try (KafkaJsonSchemaSerializer<Order> writer = new KafkaJsonSchemaSerializer<>();
         KafkaJsonSchemaDeserializer<Order> reader = new KafkaJsonSchemaDeserializer<>()) {
      writer.configure(config, false); reader.configure(Map.of("schema.registry.url", args[0], "json.value.type", Order.class.getName()), false);
      byte[] bytes = writer.serialize("json-orders", new Order("order-2", 42));
      Order result = reader.deserialize("json-orders", bytes);
      check(result.id.equals("order-2") && result.quantity == 42, "JSON mismatch");
      System.out.println("JSON schema " + id(bytes) + " passed");
    }
    try (KafkaProtobufSerializer<com.google.protobuf.Message> writer = new KafkaProtobufSerializer<>();
         KafkaProtobufDeserializer<DynamicMessage> reader = new KafkaProtobufDeserializer<>()) {
      writer.configure(config, false); reader.configure(config, false);
      for (com.google.protobuf.Message value : new com.google.protobuf.Message[] {
          StringValue.of("first"), Value.newBuilder().setStringValue("second").build()}) {
        String topic = value instanceof StringValue ? "proto-wrappers" : "proto-values";
        byte[] bytes = writer.serialize(topic, value);
        DynamicMessage result = reader.deserialize(topic, bytes);
        check(result.getDescriptorForType().getFullName().equals(value.getDescriptorForType().getFullName()), "Protobuf type mismatch");
        check(result.toByteString().equals(value.toByteString()), "Protobuf data mismatch");
        System.out.println("Protobuf schema " + id(bytes) + " passed");
      }
      DynamicMessage referenced = referencedMessage();
      byte[] bytes = writer.serialize("proto-reference", referenced);
      DynamicMessage result = reader.deserialize("proto-reference", bytes);
      check(result.getDescriptorForType().getFullName().equals("example.Order"), "Reference type mismatch");
      check(result.toByteString().equals(referenced.toByteString()), "Reference data mismatch");
      System.out.println("Protobuf reference schema " + id(bytes) + " passed");
    }
    try (KafkaProtobufSerializer<com.google.protobuf.Message> writer = new KafkaProtobufSerializer<>();
         KafkaProtobufDeserializer<DynamicMessage> reader = new KafkaProtobufDeserializer<>()) {
      writer.configure(Map.of("schema.registry.url", args[0], "normalize.schemas", true), false);
      reader.configure(config, false);
      DynamicMessage referenced = referencedMessage();
      byte[] bytes = writer.serialize("proto-reference-normalized", referenced);
      DynamicMessage result = reader.deserialize("proto-reference-normalized", bytes);
      check(result.getDescriptorForType().getFullName().equals("example.Order"), "Normalized reference type mismatch");
      check(result.toByteString().equals(referenced.toByteString()), "Normalized reference data mismatch");
      System.out.println("Protobuf reference schema " + id(bytes) + " passed");
    }
  }
}
