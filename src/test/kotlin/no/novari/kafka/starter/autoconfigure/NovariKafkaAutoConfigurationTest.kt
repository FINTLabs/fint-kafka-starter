package no.novari.kafka.starter.autoconfigure

import no.novari.kafka.starter.NovariKafkaProperties
import no.novari.kafka.starter.producer.OriginHeaderProducerInterceptor
import no.novari.kafka.starter.topic.EventTopicConfig
import no.novari.kafka.starter.topic.KafkaTopics
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.header.internals.RecordHeaders
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource
import org.springframework.beans.factory.config.BeanExpressionContext
import org.springframework.beans.factory.getBean
import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.boot.test.context.assertj.AssertableApplicationContext
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.config.ContainerCustomizer
import org.springframework.kafka.config.MethodKafkaListenerEndpoint
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer
import org.springframework.kafka.support.LoggingProducerListener
import org.springframework.kafka.support.ProducerListener
import org.springframework.kafka.support.converter.JacksonJsonMessageConverter
import org.springframework.kafka.support.converter.MessagingMessageConverter
import org.springframework.kafka.support.converter.RecordMessageConverter
import org.springframework.kafka.support.serializer.JacksonJsonSerializer
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory
import org.springframework.test.util.ReflectionTestUtils
import tools.jackson.databind.PropertyNamingStrategies
import tools.jackson.databind.json.JsonMapper
import java.time.Duration

class NovariKafkaAutoConfigurationTest {
    // ApplicationContextRunner does not run EnvironmentPostProcessors, so it runs as an initializer after the properties.
    private val runnerWithoutApplicationId =
        ApplicationContextRunner()
            .withInitializer {
                NovariKafkaDefaultsEnvironmentPostProcessor().postProcessEnvironment(
                    it.environment,
                    SpringApplication(),
                )
            }.withConfiguration(
                AutoConfigurations.of(
                    JacksonAutoConfiguration::class.java,
                    KafkaAutoConfiguration::class.java,
                    NovariKafkaAutoConfiguration::class.java,
                    NovariKafkaProducerListenerAutoConfiguration::class.java,
                ),
            )

    private val runner = runnerWithoutApplicationId.withPropertyValues("novari.kafka.application-id=app")

    class Default(
        val property: String,
        val value: String,
        val override: String,
        val actual: (AssertableApplicationContext) -> Any?,
    ) {
        override fun toString() = property
    }

    @ParameterizedTest
    @MethodSource("defaults")
    fun `sets the fint default`(default: Default) {
        runner.run { assertThat(default.actual(it).toString()).isEqualTo(default.value) }
    }

    @ParameterizedTest
    @MethodSource("defaults")
    fun `the application overrides the fint default`(default: Default) {
        runner
            .withPropertyValues("${default.property}=${default.override}")
            .run { assertThat(default.actual(it).toString()).isEqualTo(default.override) }
    }

    @Test
    fun `SpringApplication default properties override the fint default`() {
        val application =
            SpringApplication(EmptyConfiguration::class.java).apply {
                setDefaultProperties(mapOf("spring.kafka.consumer.auto-offset-reset" to "latest"))
            }
        application.run().use {
            assertThat(it.environment.getProperty("spring.kafka.consumer.auto-offset-reset")).isEqualTo("latest")
        }
    }

    @Configuration
    class EmptyConfiguration

    @Test
    fun `a failed send is logged without the record contents`() {
        runner.run { context ->
            val listener = context.getBean<ProducerListener<*, *>>()
            assertThat(listener).isInstanceOf(LoggingProducerListener::class.java)
            assertThat(ReflectionTestUtils.getField(listener, "includeContents")).isEqualTo(false)
        }
    }

    @Test
    fun `the application's own producer listener is kept`() {
        val own = object : ProducerListener<Any, Any> {}
        runner.withBean("ownProducerListener", ProducerListener::class.java, { own }).run { context ->
            assertThat(context.getBean<ProducerListener<*, *>>()).isSameAs(own)
        }
    }

    @Test
    fun `leaves fetch max bytes at the Kafka default`() {
        runner.run { assertThat(it.consumerConfig()).doesNotContainKey(ConsumerConfig.FETCH_MAX_BYTES_CONFIG) }
    }

    @Test
    fun `client-id is application-id and org-id`() {
        runner
            .withPropertyValues("novari.kafka.topic.org-id=afk-no")
            .run { assertThat(it.consumerConfig()[ConsumerConfig.CLIENT_ID_CONFIG]).isEqualTo("app-afk-no") }
    }

    @Test
    fun `each listener gets its own client-id`() {
        runner.withPropertyValues("novari.kafka.topic.org-id=afk-no").run {
            assertThat(it.listenerClientId("first")).isEqualTo("app-afk-no-first")
            assertThat(it.listenerClientId("second")).isEqualTo("app-afk-no-second")
        }
    }

    @Test
    fun `the listener's own client-id prefix wins`() {
        runner.run { assertThat(it.listenerClientId("listener", clientIdPrefix = "own")).isEqualTo("own") }
    }

    @Test
    fun `leaves the client-id alone for a container made without a listener id`() {
        runner.run {
            val container = it.getBean<ConcurrentKafkaListenerContainerFactory<*, *>>().createContainer("topic")
            assertThat(container.containerProperties.clientId).isEmpty()
        }
    }

    @Test
    fun `leaves the client-id alone without one configured`() {
        runnerWithoutApplicationId.run { assertThat(it.listenerClientId("listener")).isEmpty() }
    }

    @Test
    fun `backs off for the application's own container customizer`() {
        runner
            .withBean(ContainerCustomizer::class.java, {
                ContainerCustomizer<Any, Any, ConcurrentMessageListenerContainer<Any, Any>> {}
            })
            .run { assertThat(it.listenerClientId("listener")).isEmpty() }
    }

    @Test
    fun `application-id falls back to spring application name`() {
        runnerWithoutApplicationId.withPropertyValues("spring.application.name=name").run {
            assertThat(it.getBean<NovariKafkaProperties>().applicationId).isEqualTo("name")
            assertThat(it.consumerConfig()[ConsumerConfig.CLIENT_ID_CONFIG]).isEqualTo("name")
            assertThat(it.producerConfig()[OriginHeaderProducerInterceptor.ORIGIN_APPLICATION_ID_PRODUCER_CONFIG])
                .isEqualTo("name")
        }
    }

    @Test
    fun `serializes values with the application's JsonMapper and writes the type header`() {
        runner
            .withBean(JsonMapper::class.java, {
                JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE).build()
            })
            .run {
                val headers = RecordHeaders()
                val bytes = it.producerFactory().valueSerializer!!.serialize("topic", headers, Dto("x"))

                assertThat(String(bytes)).isEqualTo("""{"some_value":"x"}""")
                assertThat(String(headers.lastHeader("__TypeId__").value())).isEqualTo(Dto::class.java.name)
            }
    }

    @Test
    fun `registers the JSON message converter`() {
        runner.run {
            assertThat(
                it,
            ).getBean(RecordMessageConverter::class.java).isInstanceOf(JacksonJsonMessageConverter::class.java)
        }
    }

    @Test
    fun `backs off for the application's own message converter`() {
        runner
            .withBean(RecordMessageConverter::class.java, { MessagingMessageConverter() })
            .run {
                assertThat(it)
                    .getBean(RecordMessageConverter::class.java)
                    .isExactlyInstanceOf(MessagingMessageConverter::class.java)
            }
    }

    @Test
    fun `backs off for the application's own producer factory customizer`() {
        runner
            .withBean("novariKafkaProducerFactoryCustomizer", DefaultKafkaProducerFactoryCustomizer::class.java, {
                DefaultKafkaProducerFactoryCustomizer {}
            })
            .run { assertThat(it.producerFactory().valueSerializer).isNull() }
    }

    @Test
    fun `ignores the fint-kafka 6 key fint kafka enable-ssl`() {
        runner
            .withPropertyValues("fint.kafka.enable-ssl=true")
            .run { assertThat(it.consumerConfig()).doesNotContainKey("security.protocol") }
    }

    @Test
    fun `topic names resolve in SpEL`() {
        runner
            .withPropertyValues("novari.kafka.topic.org-id=afk-no", "novari.kafka.topic.domain-context=flyt")
            .withUserConfiguration(UserTopicConfig::class.java)
            .run {
                val resolver = it.beanFactory.beanExpressionResolver!!
                val spel = BeanExpressionContext(it.beanFactory, null)
                assertThat(resolver.evaluate("#{@userTopic.name}", spel)).isEqualTo("afk-no.flyt.event.user")
            }
    }

    @Test
    fun `topics get 2 replicas by default`() {
        runner.run {
            val topics = it.getBean<KafkaTopics>()
            val topic = topics.newTopic(topics.event("x", "afk-no", "flyt"), EventTopicConfig(Duration.ofDays(1)))
            assertThat(topic.replicationFactor()).isEqualTo(2.toShort())
        }
    }

    @Test
    fun `fails at startup with the property name on an invalid topic default`() {
        runner
            .withPropertyValues("novari.kafka.topic.org-id=afk.no")
            .run {
                assertThat(it).hasFailed()
                assertThat(it.startupFailure).rootCause().hasMessageStartingWith(
                    "Topic name part 'novari.kafka.topic.org-id' ('afk.no') contains '.'.",
                )
            }
    }

    @Configuration
    class UserTopicConfig {
        @Bean
        fun userTopic(topics: KafkaTopics) = topics.event("user")
    }

    class Listener {
        fun listen(value: String) = Unit
    }

    data class Dto(
        val someValue: String,
    )

    companion object {
        private fun AssertableApplicationContext.listenerClientId(
            id: String,
            clientIdPrefix: String? = null,
        ): String {
            val endpoint =
                MethodKafkaListenerEndpoint<Any, Any>().apply {
                    this.id = id
                    this.clientIdPrefix = clientIdPrefix
                    setTopics("topic")
                    bean = Listener()
                    method = Listener::class.java.getMethod("listen", String::class.java)
                    setMessageHandlerMethodFactory(DefaultMessageHandlerMethodFactory().apply { afterPropertiesSet() })
                }
            return getBean<ConcurrentKafkaListenerContainerFactory<*, *>>()
                .createListenerContainer(endpoint)
                .containerProperties.clientId
        }

        private fun AssertableApplicationContext.consumerConfig() =
            getBean<DefaultKafkaConsumerFactory<*, *>>().configurationProperties

        @Suppress("UNCHECKED_CAST")
        private fun AssertableApplicationContext.producerFactory() =
            getBean<DefaultKafkaProducerFactory<*, *>>() as DefaultKafkaProducerFactory<Any, Any>

        private fun AssertableApplicationContext.producerConfig() = producerFactory().configurationProperties

        private fun AssertableApplicationContext.kafkaProperties() = getBean<KafkaProperties>()

        @JvmStatic
        fun defaults() =
            listOf(
                Default("spring.kafka.consumer.auto-offset-reset", "earliest", "latest") {
                    it.consumerConfig()[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG]
                },
                Default("spring.kafka.consumer.properties.max.partition.fetch.bytes", "3145728", "1048576") {
                    it.consumerConfig()[ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG]
                },
                Default("spring.kafka.producer.properties.max.request.size", "3145728", "1048576") {
                    it.producerConfig()[ProducerConfig.MAX_REQUEST_SIZE_CONFIG]
                },
                Default(
                    "spring.kafka.producer.value-serializer",
                    JacksonJsonSerializer::class.java.name,
                    "org.apache.kafka.common.serialization.StringSerializer",
                ) {
                    val factory = it.producerFactory()
                    (
                        factory.valueSerializer?.javaClass
                            ?: factory.configurationProperties[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] as Class<*>
                    ).name
                },
                Default(
                    "spring.kafka.producer.properties.interceptor.classes",
                    OriginHeaderProducerInterceptor::class.java.name,
                    "com.example.OtherInterceptor",
                ) { it.producerConfig()[ProducerConfig.INTERCEPTOR_CLASSES_CONFIG] },
                Default("spring.kafka.producer.properties.origin.application.id", "app", "other") {
                    it.producerConfig()[OriginHeaderProducerInterceptor.ORIGIN_APPLICATION_ID_PRODUCER_CONFIG]
                },
                Default("spring.kafka.client-id", "app", "other") {
                    it.consumerConfig()[ConsumerConfig.CLIENT_ID_CONFIG]
                },
                Default("spring.kafka.admin.modify-topic-configs", "true", "false") {
                    it.kafkaProperties().admin.isModifyTopicConfigs
                },
                Default("spring.kafka.admin.fail-fast", "true", "false") {
                    it.kafkaProperties().admin.isFailFast
                },
                Default("spring.kafka.listener.observation-enabled", "true", "false") {
                    it
                        .getBean(
                            ConcurrentKafkaListenerContainerFactory::class.java,
                        ).containerProperties.isObservationEnabled
                },
                Default("spring.kafka.listener.auth-exception-retry-interval", "PT30S", "PT1M") {
                    it
                        .getBean(
                            ConcurrentKafkaListenerContainerFactory::class.java,
                        ).containerProperties.authExceptionRetryInterval
                },
                Default("spring.kafka.template.observation-enabled", "true", "false") {
                    it.kafkaProperties().template.isObservationEnabled
                },
            )
    }
}
