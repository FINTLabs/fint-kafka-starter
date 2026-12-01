package no.novari.kafka.starter.autoconfigure

import no.novari.kafka.starter.producer.OriginHeaderProducerInterceptor
import org.springframework.boot.EnvironmentPostProcessor
import org.springframework.boot.SpringApplication
import org.springframework.core.Ordered
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.kafka.support.serializer.JacksonJsonSerializer
import org.springframework.util.unit.DataSize

/**
 * Adds the fint defaults as the property source with the lowest precedence, so they show in `/actuator/env` and any
 * `spring.kafka.*` key set by the application wins, including `SpringApplication.setDefaultProperties`.
 */
internal class NovariKafkaDefaultsEnvironmentPostProcessor :
    EnvironmentPostProcessor,
    Ordered {
    override fun getOrder() = Ordered.LOWEST_PRECEDENCE

    override fun postProcessEnvironment(
        environment: ConfigurableEnvironment,
        application: SpringApplication,
    ) {
        val applicationId =
            environment.getProperty("novari.kafka.application-id") ?: environment.getProperty("spring.application.name")
        val orgId = environment.getProperty("novari.kafka.topic.org-id")
        val defaults =
            buildMap<String, Any> {
                put("spring.kafka.consumer.auto-offset-reset", "earliest")
                put("spring.kafka.consumer.properties[max.partition.fetch.bytes]", THREE_MIB.toBytes())
                put("spring.kafka.producer.properties[max.request.size]", THREE_MIB.toBytes())
                put("spring.kafka.producer.value-serializer", JacksonJsonSerializer::class.java.name)
                put(
                    "spring.kafka.producer.properties[interceptor.classes]",
                    OriginHeaderProducerInterceptor::class.java.name,
                )
                put("spring.kafka.admin.modify-topic-configs", "true")
                // As in fint-kafka 6, where topics were created during startup: fail startup if they cannot be created.
                put("spring.kafka.admin.fail-fast", "true")
                put("spring.kafka.listener.observation-enabled", "true")
                // Without it a listener stops for good on an authentication or authorization error, and nothing reports
                // it: the starter has no Kafka health. Retrying recovers once kafkarator has rotated the credentials.
                put("spring.kafka.listener.auth-exception-retry-interval", "30s")
                put("spring.kafka.template.observation-enabled", "true")
                if (applicationId != null) {
                    put("novari.kafka.application-id", applicationId)
                    put(
                        "spring.kafka.producer.properties[${OriginHeaderProducerInterceptor.ORIGIN_APPLICATION_ID_PRODUCER_CONFIG}]",
                        applicationId,
                    )
                    put("spring.kafka.client-id", listOfNotNull(applicationId, orgId).joinToString("-"))
                }
            }
        // Skip keys the application already sets. Boot only moves SpringApplication.setDefaultProperties last after
        // this runs, so without the filter those defaults would lose to ours.
        val missing = defaults.filterKeys { !environment.containsProperty(it) }
        environment.propertySources.addLast(MapPropertySource(PROPERTY_SOURCE_NAME, missing))
    }

    private companion object {
        const val PROPERTY_SOURCE_NAME = "novariKafkaDefaults"
        val THREE_MIB = DataSize.ofMegabytes(3)
    }
}
