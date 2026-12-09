/**
 * Copyright (c) 2018, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.powsybl.afs.ws.server.utils;

import io.jsonwebtoken.Jwts;

import java.security.Key;

/**
 * @author Ali Tahanout {@literal <ali.tahanout at rte-france.com>}
 * @deprecated This class is not useful anymore, and will be removed (see {@link JwtTokenNeededFilter}).
 */
@SuppressWarnings("removal")
@Deprecated(since = "7.3.1", forRemoval = true)
public class SimpleKeyGenerator implements KeyGenerator {

    @Override
    public Key generateKey() {
        return Jwts.SIG.HS512.key().build();
    }
}
