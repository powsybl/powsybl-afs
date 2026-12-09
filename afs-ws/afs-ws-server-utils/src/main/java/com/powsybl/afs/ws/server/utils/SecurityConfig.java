/**
 * Copyright (c) 2018, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.powsybl.afs.ws.server.utils;

import com.powsybl.commons.config.PlatformConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * @author Geoffroy Jamgotchian {@literal <geoffroy.jamgotchian at rte-france.com>}
 */
public class SecurityConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(SecurityConfig.class);
    private static final long DEFAULT_TOKEN_VALIDITY = 3600L; // minutes
    private static final boolean DEFAULT_SKIP_TOKEN_VALIDITY_CHECK = false;
    private static final boolean DEFAULT_ALLOW_GROOVY_SCRIPTS_EVALUATION = false;

    @Deprecated(since = "7.3.1", forRemoval = true)
    private long tokenValidity;
    @Deprecated(since = "7.3.1", forRemoval = true)
    private boolean skipTokenValidityCheck;
    private boolean allowGroovyScriptsEvaluation;

    private static long checkTokenValidity(long tokenValidity) {
        if (tokenValidity < 1) {
            throw new IllegalArgumentException("Invalid token validity");
        }
        return tokenValidity;
    }

    public static SecurityConfig load(PlatformConfig platformConfig) {
        Objects.requireNonNull(platformConfig);

        return platformConfig.getOptionalModuleConfig("security")
                .map(securityConfig -> {
                    long tokenValidity = securityConfig.getOptionalLongProperty("token-validity")
                            .orElse(DEFAULT_TOKEN_VALIDITY);
                    boolean skipTokenValidityCheck = securityConfig.getOptionalBooleanProperty("skip-token-validity-check")
                            .orElse(DEFAULT_SKIP_TOKEN_VALIDITY_CHECK);
                    if (skipTokenValidityCheck) {
                        LOGGER.warn("The option 'skip-token-validity-check' is set to true. No authentication validation is performed by AFS.");
                        LOGGER.warn("Make sure you protect the AFS entrypoints with your own authentication management.");
                    }
                    boolean allowGroovyScriptsEvaluation = securityConfig.getOptionalBooleanProperty("allow-groovy-scripts-evaluation")
                            .orElse(DEFAULT_ALLOW_GROOVY_SCRIPTS_EVALUATION);
                    if (allowGroovyScriptsEvaluation) {
                        LOGGER.warn("Groovy scripts evaluation is enabled. " +
                                "Make sure the corresponding AFS entrypoint is protected and to only accept scripts from trusted sources.");
                    }
                    return new SecurityConfig(tokenValidity, skipTokenValidityCheck, allowGroovyScriptsEvaluation);
                })
                .orElseGet(() ->
                        new SecurityConfig(DEFAULT_TOKEN_VALIDITY, DEFAULT_SKIP_TOKEN_VALIDITY_CHECK, DEFAULT_ALLOW_GROOVY_SCRIPTS_EVALUATION)
                );
    }

    /**
     * @deprecated Will be removed. Use the 3 args constructor instead.
     */
    @Deprecated(since = "7.3.1", forRemoval = true)
    public SecurityConfig(long tokenValidity, boolean skipTokenValidityCheck) {
        this(tokenValidity, skipTokenValidityCheck, DEFAULT_ALLOW_GROOVY_SCRIPTS_EVALUATION);
    }

    /**
     * @deprecated Will be removed: the <code>tokenValidity</code> and <code>skipTokenValidityCheck</code>.
     */
    @Deprecated(since = "7.3.1", forRemoval = true)
    public SecurityConfig(long tokenValidity, boolean skipTokenValidityCheck, boolean allowGroovyScriptsEvaluation) {
        this.tokenValidity = checkTokenValidity(tokenValidity);
        this.skipTokenValidityCheck = skipTokenValidityCheck;
        this.allowGroovyScriptsEvaluation = allowGroovyScriptsEvaluation;
    }

    public SecurityConfig(boolean allowGroovyScriptsEvaluation) {
        this.tokenValidity = DEFAULT_TOKEN_VALIDITY;
        this.skipTokenValidityCheck = DEFAULT_SKIP_TOKEN_VALIDITY_CHECK;
        this.allowGroovyScriptsEvaluation = allowGroovyScriptsEvaluation;
    }

    /**
     * @deprecated will be removed soon
     */
    @Deprecated(since = "7.3.1", forRemoval = true)
    public long getTokenValidity() {
        return tokenValidity;
    }

    /**
     * @deprecated will be removed soon
     */
    @Deprecated(since = "7.3.1", forRemoval = true)
    public void setTokenValidity(long tokenValidity) {
        this.tokenValidity = checkTokenValidity(tokenValidity);
    }

    /**
     * @deprecated will be removed soon
     */
    @Deprecated(since = "7.3.1", forRemoval = true)
    public boolean isSkipTokenValidityCheck() {
        return skipTokenValidityCheck;
    }

    /**
     * @deprecated will be removed soon
     */
    @Deprecated(since = "7.3.1", forRemoval = true)
    public void setSkipTokenValidityCheck(boolean skipTokenValidityCheck) {
        this.skipTokenValidityCheck = skipTokenValidityCheck;
    }

    public boolean isAllowGroovyScriptsEvaluation() {
        return allowGroovyScriptsEvaluation;
    }

    public void setAllowGroovyScriptsEvaluation(boolean allowGroovyScriptsEvaluation) {
        this.allowGroovyScriptsEvaluation = allowGroovyScriptsEvaluation;
    }
}
