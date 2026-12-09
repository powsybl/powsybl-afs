/**
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 * SPDX-License-Identifier: MPL-2.0
 */
package com.powsybl.afs.network.server;

import com.powsybl.afs.ProjectFile;
import com.powsybl.afs.ext.base.ProjectCase;
import com.powsybl.afs.ext.base.ScriptType;
import com.powsybl.afs.ws.server.utils.AppDataBean;
import com.powsybl.afs.ws.server.utils.SecurityConfig;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

/**
 * @author Olivier Perrin {@literal <olivier.perrin at rte-france.com>}
 */
@ExtendWith(MockitoExtension.class)
class NetworkCacheServerTest {

    @Mock
    private AppDataBean appDataBean;

    @Mock
    private ProjectCase projectCase;

    @Test
    void queryNetworkUnavailableWhenDisabled() {
        NetworkCacheServer server = new NetworkCacheServer(appDataBean);
        String script = "script";
        try (Response response = server.queryNetwork("fs", "node", ScriptType.GROOVY, script)) {
            assertEquals(403, response.getStatus()); // Service unavailable
        }

        // The service was not called
        verify(projectCase, never()).queryNetwork(ScriptType.GROOVY, script);
    }

    @Test
    void queryNetworkReturnsResultWhenEnabled() {
        String script = "script";
        String result = "result";

        when(appDataBean.getProjectFile("fs", "node", ProjectFile.class, ProjectCase.class))
                .thenReturn(projectCase);
        when(projectCase.queryNetwork(ScriptType.GROOVY, script)).thenReturn(result);

        // Dirty reflection to change the configuration.

        SecurityConfig securityConfig = new SecurityConfig(true);
        NetworkCacheServer server = new NetworkCacheServer(securityConfig, appDataBean);

        try (Response response = server.queryNetwork("fs", "node", ScriptType.GROOVY, script)) {
            assertEquals(200, response.getStatus()); // Success
            assertEquals(result, response.getEntity());
        }

        // The service was called
        verify(projectCase).queryNetwork(ScriptType.GROOVY, script);
    }
}
