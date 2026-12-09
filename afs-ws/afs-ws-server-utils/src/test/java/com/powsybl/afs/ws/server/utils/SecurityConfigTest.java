/**
 * Copyright (c) 2026, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 * SPDX-License-Identifier: MPL-2.0
 */
package com.powsybl.afs.ws.server.utils;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.powsybl.commons.config.PlatformConfig;
import com.powsybl.commons.config.PropertiesModuleConfigRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * @author Benjamin Massif {@literal <benjamin.massif at rte-france.com>}
 * @author Olivier Perrin {@literal <olivier.perrin at rte-france.com>}
 */
@SuppressWarnings("removal")
class SecurityConfigTest {

    @Test
    void testDefaultValues() {
        SecurityConfig securityConfig = SecurityConfig.load(PlatformConfig.defaultConfig());

        assertFalse(securityConfig.isSkipTokenValidityCheck());
        assertFalse(securityConfig.isAllowGroovyScriptsEvaluation());
        assertEquals(3600L, securityConfig.getTokenValidity());
    }

    @ParameterizedTest
    @CsvSource({"7200, true, false", "3500, false, true"})
    void testChangedValues(long validity, boolean skipTokenValidityCheck, boolean allowGroovyScriptsEvaluation) throws IOException {
        try (FileSystem fileSystem = Jimfs.newFileSystem(Configuration.unix())) {
            Path cfgDir = Files.createDirectory(fileSystem.getPath("config"));
            Properties props = new Properties();
            props.setProperty("token-validity", Long.toString(validity));
            props.setProperty("skip-token-validity-check", Boolean.toString(skipTokenValidityCheck));
            props.setProperty("allow-groovy-scripts-evaluation", Boolean.toString(allowGroovyScriptsEvaluation));

            try (Writer w = Files.newBufferedWriter(cfgDir.resolve("security.properties"), StandardCharsets.UTF_8)) {
                props.store(w, null);
            }
            PlatformConfig platformConfig = new PlatformConfig(new PropertiesModuleConfigRepository(cfgDir), cfgDir);

            SecurityConfig securityConfig = SecurityConfig.load(platformConfig);
            assertEquals(validity, securityConfig.getTokenValidity());
            assertEquals(skipTokenValidityCheck, securityConfig.isSkipTokenValidityCheck());
            assertEquals(allowGroovyScriptsEvaluation, securityConfig.isAllowGroovyScriptsEvaluation());
        }
    }
}
