
package io.continuum.scheduler;

import io.continuum.core.fault.FaultFilter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(
        name = "continuum.faults.enabled",
        havingValue = "true"
)
public class FaultConfiguration {

    @Bean
    public FaultFilter faultFilter() {
        return new FaultFilter();
    }
}
