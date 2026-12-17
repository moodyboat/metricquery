package metricquery.integration;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import java.util.Collection;
import java.util.Collections;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Use the portal's normal authenticated tenant list with the same caller ticket. */
@Configuration(proxyBeanMethods = false)
public class SchedulerTenantClient {
    @Bean
    public RequestInterceptor schedulerTenantLookup() {
        return SchedulerTenantClient::forward;
    }

    static void forward(RequestTemplate request) {
        if (request.feignTarget() == null || !"auth-service".equals(request.feignTarget().name())
                || !"GET".equals(request.method())
                || !"/loginAfter/getUserTenantListByToken".equals(request.path())) return;
        Collection<String> tickets = request.queries().get("bdaptoken");
        if (tickets == null || tickets.size() != 1) throw new IllegalArgumentException("Missing portal session");
        String ticket = tickets.iterator().next();
        if (ticket == null || ticket.isEmpty()) throw new IllegalArgumentException("Empty portal session");
        request.query("bdaptoken", Collections.emptyList());
        request.removeHeader("bdaptoken");
        request.header("bdaptoken", ticket);
        request.uri("/loginAfter/getUserTenantList", false);
    }
}
