package no.novari.kafka.starter.autoconfigure

import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.kafka.support.LoggingProducerListener
import org.springframework.kafka.support.ProducerListener

/**
 * Runs before [KafkaAutoConfiguration], which only adds its own listener when there is none. That one logs up to 100
 * characters of the record when a send fails, and records can hold personal data. fint-kafka logged only the topic and
 * the exception.
 */
@AutoConfiguration(before = [KafkaAutoConfiguration::class])
internal class NovariKafkaProducerListenerAutoConfiguration {
    @Bean
    @ConditionalOnMissingBean(ProducerListener::class)
    fun kafkaProducerListener(): LoggingProducerListener<Any, Any> =
        LoggingProducerListener<Any, Any>().apply { setIncludeContents(false) }
}
