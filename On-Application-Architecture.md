## On Application Architecture

### Kafka Integration

First things first: We need to integrate the Kafka Client API into our solution by providing a small `kafkasampler-kafka-adapter` that implements a couple of abstractions that we can use to get started. This Kafka Adapter provides abstractions for message encoding as well as a producer and consumer that work out of the box with these abstractions. The design goal is that an application that uses the adapter simply provides a codec that negotiates between the application-level message types and a message format that Kafka understands.

#### Message Codecs

An `Encoder` knows how to encode instances of a certain input type - call it `I` - to instances of a certain output type - call it `O`. The input type would be your application-level data type, for instances a data holder like the following `Message` class:

```java
@RequiredArgsConstructor
@Getter
class Message {
  private final UUID messageId;
  private final String messageBody;
}
```

The output type would be something that the underlying Kafka serializer is able to write to a Kafka log. Apache Kafka comes with a variety of [serializers](https://kafka.apache.org/0100/javadoc/org/apache/kafka/common/serialization/Serializer.html) (and their resp. deserializers for the inverse operation). We transform instances of class `Message` to a `String` which is written to a Kafka log using `org.apache.kafka.common.serialization.StringSerializer`.

Hence, an `Encoder` must also know which Kafka serializer is compatible with the output type `O`. We can express that easily using the following interface.

```java
import org.apache.kafka.common.serialization.Serializer;

import java.util.Optional;

public interface Encoder<I, O> {
  /**
   * Encodes the given input of type {@code I} to an output of type {@code O}.
   */
  Optional<O> encode(I input);
  
  /**
   * @return
   *   The {@link Serializer} that is compatible with the output type {@code O}
   *   of this {@code Encoder}
   */
  Class<? extends Serializer<O>> underlyingKafkaSerializer();
}
```

A `Decoder` provides the inverse operation to an `Encoder`. Hence, it actually is encoder in which input type `I` and `O` swap positions. But since Kafka uses a dedicated type for its `Deserializers`, we have to provide a dedicated interface as well.

For class `Message`, the `Decoder` would tie the underlying Kafka deserializer to `org.apache.kafka.common.serialization.StringDeserializer` and provide the means to transform the resulting `String` back to an instance of `Message`.
 
```java
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Optional

public interface Decoder<I, O> {
  /**
   * Decodes the given input of type {@code I} to an output of type {@code O}.
   */
  Optional<O> decode(InputType I);
  
  /**
   * @return
   *   The {@link Deserializer} that is compatible with the input type {@code I}
   *   of this {@code Decoder}
   */
  Class<? extends Deserializer<I>> underlyingKafkaDeserializer();
}

```

Note that the input type `I` for the `Decoder` is the output type `O` of a corresponding `Encoder`.

A `Codec` ties both `Encoder` and `Decoder` together in such a way that they form a bijective mapping between their types.

```java
public interface Codec<I, O> extends Encoder<I, O>, Decoder<O, I> {
}
```

Note that the `Codec` properly swaps the positions of the input type `I` wrt. to `Encoder` and `Decoder` (same goes for output type `O`).

The idea is that applications one have to build the resp. `Codec` to write application-level data types to a Kafka log and read them back off of it. A viable solution for our example using class `Message` could be to implement a `JsonCodec<T>` (e.g. using Jackson) that implements `Codec<T, String>` and transforms instances of `Message` to the corresponding JSON string. This JSON string could be serialized using Kafka's `StringSerializer` and deserialized using `StringDeserializer`.

#### Message Processors

A `Processor` sits on the consuming side and handles application-level data types. Processing such data types may involve I/O, hence the processing logic should be decoupled from the execution of the `Consumer` that read the data off of a Kafka log that it is subscribed to. We can express the contract for a `Processor` using the following interface.

```java
import java.util.concurrent.CompletableFuture

public interface Processor<MessageType> {
  CompletableFuture<Void> process(MessageType message);
}
```

Following the example from the previous section, we would use a `Processor<Message>` to handle instances of class `Message`.

#### Producing and Consuming Kafka Messages

Classes `Producer` and `Consumer` provide wrappers around underlying Kafka producers and consumers. They can be used to commit messages to a Kafka log and consume them afterwards. Both classes have to be configured with either `ProducerSettings` or `ConsumerSettings`. These settings close over properties that are directly fed into the underlying Kafka [producer](https://kafka.apache.org/0100/documentation.html#producerconfigs) or [consumer](https://kafka.apache.org/0100/documentation.html#newconsumerconfigs) and set the contract for serializing messages by providing a `Codec` for both `Producer` and `Consumer`.

The integration test `ProduceAndConsumeMessageIT` in module `kafkasampler-it` shows how to use a producer and a consumer that share the same `Codec`.