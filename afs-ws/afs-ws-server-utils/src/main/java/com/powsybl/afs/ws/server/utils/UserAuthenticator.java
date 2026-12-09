/**
 * Copyright (c) 2018, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.powsybl.afs.ws.server.utils;

import com.powsybl.commons.net.UserProfile;

/**
 * @author Ali Tahanout {@literal <ali.tahanout at rte-france.com>}
 * @deprecated This class is not used and will be removed soon.
 */
@Deprecated(since = "7.3.1", forRemoval = true)
public interface UserAuthenticator {

    UserProfile check(String login, String password);
}
