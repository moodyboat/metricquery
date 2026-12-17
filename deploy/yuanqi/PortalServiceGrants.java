package metricquery.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpSession;
import javax.sql.DataSource;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;

/** Embedded integration for a portal whose session contains identity only. */
public final class PortalServiceGrants implements ApplicationContextInitializer<ConfigurableApplicationContext>, Filter {
    private static final String SQL =
        "SELECT DISTINCT r.id, m.id FROM dapbdapdb.bdap_sec_role_member rm " +
        "JOIN dapbdapdb.bdap_sec_role r ON r.id = rm.role_id " +
        "JOIN dapbdapdb.bdap_sec_role_menu g ON g.role_id = r.id " +
        "JOIN dapbdapdb.bdap_sec_menu m ON m.id = g.menu_id " +
        "JOIN dapbdapdb.bdap_admin_app_sys a ON a.id = m.app_id " +
        "WHERE a.code = 'DATAAPI' AND m.menu_type = 3 " +
        "AND rm.staff_id = ? AND rm.status = '1' AND rm.del_flag = '0' " +
        "AND r.status = '1' AND r.del_flag = '0' AND (r.app_id IS NULL OR r.app_id = a.id) " +
        "AND r.tenant_id = ? AND rm.tenant_id = r.tenant_id AND g.tenant_id = r.tenant_id " +
        "AND r.project_id IN ('-1', ?) AND rm.project_id = r.project_id AND g.project_id = r.project_id " +
        "AND BINARY m.url = ? AND BINARY m.methond_type = ?";
    private final ObjectMapper json = new ObjectMapper();
    private ConfigurableApplicationContext container;

    @Override public void initialize(ConfigurableApplicationContext ctx) {
        container = ctx;
        FilterRegistrationBean<Filter> registration = new FilterRegistrationBean<>();
        registration.setFilter(this);
        registration.addUrlPatterns("/ods/*");
        registration.setOrder(Integer.MIN_VALUE + 100);
        ctx.getBeanFactory().registerSingleton("metricqueryServiceGrants", registration);
    }

    private JsonNode actor(String ticket) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(
            "http://127.0.0.1:5000/getUserInfo?appCode=DATAAPI").openConnection(java.net.Proxy.NO_PROXY);
        try {
            conn.setInstanceFollowRedirects(false);
            conn.setConnectTimeout(1500);
            conn.setReadTimeout(4000);
            conn.setRequestProperty("bdaptoken", ticket);
            if (conn.getResponseCode() != 200) return null;
            try (InputStream body = conn.getInputStream()) {
                JsonNode reply = json.readTree(body);
                if (reply == null || reply.path("code").asInt() != 200) return null;
                JsonNode user = reply.path("data");
                if (!"1".equals(user.path("status").asText())) return null;
                for (JsonNode app : user.path("apps")) {
                    if ("DATAAPI".equals(app.path("code").asText())) return user;
                }
                return null;
            }
        } finally {
            conn.disconnect();
        }
    }

    private String grant(HttpServletRequest req) throws Exception {
        String ticket = req.getHeader("bdaptoken");
        if (ticket == null || ticket.isEmpty()) return null;
        JsonNode user = actor(ticket);
        if (user == null) return null;
        Set<String> roles = new HashSet<>();
        for (JsonNode role : user.path("roles")) roles.add(role.path("id").asText());
        String tenant = user.path("tenantId").asText("");
        String id = user.path("id").asText("");
        if (tenant.isEmpty() || id.isEmpty() || roles.isEmpty()) return null;
        try (Connection c = container.getBean(DataSource.class).getConnection();
             PreparedStatement q = c.prepareStatement(SQL)) {
            q.setQueryTimeout(3);
            q.setString(1, id);
            q.setString(2, tenant);
            q.setString(3, user.path("projectId").asText("-1"));
            q.setString(4, "/dataapi-client" + req.getRequestURI());
            q.setString(5, req.getMethod());
            try (ResultSet rows = q.executeQuery()) {
                while (rows.next()) if (roles.contains(rows.getString(1))) return rows.getString(2);
            }
        }
        return null;
    }

    @Override public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        HttpServletRequest req = (HttpServletRequest) request;
        HttpSession session = req.getSession(false);
        if (session != null && (session.getAttribute("urlMap") != null ||
                session.getAttribute("noAccessUrlMap") != null)) {
            chain.doFilter(request, response);
            return;
        }
        String menu;
        try {
            menu = grant(req);
        } catch (Exception error) {
            throw new ServletException("Portal role lookup unavailable", error);
        }
        if (menu == null) {
            chain.doFilter(request, response);
            return;
        }
        session = req.getSession(true);
        String permission = req.getRequestURI() + "," + req.getMethod();
        Object grant = Collections.singletonMap(permission, menu);
        session.setAttribute("urlMap", grant);
        try {
            chain.doFilter(request, response);
        } finally {
            if (req.getSession(false) == session && session.getAttribute("urlMap") == grant) {
                session.removeAttribute("urlMap");
            }
        }
    }
}
