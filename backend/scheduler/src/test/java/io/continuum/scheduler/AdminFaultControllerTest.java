package io.continuum.scheduler;

import io.continuum.core.fault.FaultFilter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(
        value = AdminFaultController.class,
        properties = "continuum.faults.enabled=true"
)
@Import(FaultConfiguration.class)
class AdminFaultControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private FaultFilter faultFilter;

    @BeforeEach
    void setUp() {
        faultFilter.heal();
    }

    @Test
    void partitionShouldBlockPeers() throws Exception {
        mockMvc.perform(post("/admin/faults/partition")
                        .contentType("application/json")
                        .content("""
                                {
                                  "blockedPeers": ["n2", "n3"]
                                }
                                """))
                .andExpect(status().isOk());

        mockMvc.perform(get("/admin/faults"))
                .andExpect(status().isOk())
                .andExpect(content().json("[\"n2\",\"n3\"]"));
    }

    @Test
    void healShouldClearBlockedPeers() throws Exception {
        faultFilter.block(java.util.Set.of("n2", "n3"));

        mockMvc.perform(post("/admin/faults/heal"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/admin/faults"))
                .andExpect(status().isOk())
                .andExpect(content().json("[]"));
    }

    @Test
    void getFaultsShouldReturnBlockedPeers() throws Exception {
        faultFilter.block(java.util.Set.of("n2"));

        mockMvc.perform(get("/admin/faults"))
                .andExpect(status().isOk())
                .andExpect(content().json("[\"n2\"]"));
    }
}