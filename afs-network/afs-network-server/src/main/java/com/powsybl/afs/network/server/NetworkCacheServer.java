/**
 * Copyright (c) 2018, RTE (http://www.rte-france.com)
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package com.powsybl.afs.network.server;

import com.powsybl.afs.ProjectFile;
import com.powsybl.afs.ext.base.ProjectCase;
import com.powsybl.afs.ext.base.ScriptType;
import com.powsybl.afs.ws.server.utils.AppDataBean;
import com.powsybl.afs.ws.server.utils.JwtTokenNeeded;
import com.powsybl.afs.ws.server.utils.SecurityConfig;
import com.powsybl.commons.config.PlatformConfig;
import com.powsybl.iidm.network.Network;
import com.powsybl.iidm.serde.NetworkSerDe;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * @author Geoffroy Jamgotchian {@literal <geoffroy.jamgotchian at rte-france.com>}
 */
@Named
@ApplicationScoped
@Path("networkCache")
@JwtTokenNeeded
public class NetworkCacheServer {

    private static final Logger LOGGER = LoggerFactory.getLogger(NetworkCacheServer.class);
    private final SecurityConfig securityConfig;

    private final AppDataBean appDataBean;

    @Inject
    public NetworkCacheServer(AppDataBean appDataBean) {
        this(SecurityConfig.load(PlatformConfig.defaultConfig()), appDataBean);
    }

    NetworkCacheServer(SecurityConfig securityConfig, AppDataBean appDataBean) {
        this.securityConfig = securityConfig;
        this.appDataBean = appDataBean;
    }

    @GET
    @Produces(MediaType.APPLICATION_XML)
    @Path("fileSystems/{fileSystemName}/nodes/{nodeId}")
    public Response getNetwork(@PathParam("fileSystemName") String fileSystemName,
                               @PathParam("nodeId") String nodeId) {
        Network network = appDataBean.getProjectFile(fileSystemName, nodeId, ProjectFile.class, ProjectCase.class)
                .getNetwork();
        StreamingOutput streamingOutput = output -> NetworkSerDe.write(network, output);
        return Response.ok(streamingOutput).build();
    }

    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    @Produces(MediaType.TEXT_PLAIN)
    @Path("fileSystems/{fileSystemName}/nodes/{nodeId}")
    public Response queryNetwork(@PathParam("fileSystemName") String fileSystemName,
                                 @PathParam("nodeId") String nodeId,
                                 @QueryParam("scriptType") ScriptType scriptType,
                                 String scriptContent) {
        if (securityConfig.isAllowGroovyScriptsEvaluation()) {
            String resultJson = appDataBean.getProjectFile(fileSystemName, nodeId, ProjectFile.class, ProjectCase.class)
                    .queryNetwork(scriptType, scriptContent);
            return Response.ok(resultJson).build();
        } else {
            LOGGER.warn("Groovy scripts execution is disabled (`allow-groovy-scripts-evaluation` settings absent or set to false)");
            return Response.status(Response.Status.FORBIDDEN).build();
        }
    }

    @DELETE
    @Path("fileSystems/{fileSystemName}/nodes/{nodeId}")
    public Response invalidateCache(@PathParam("fileSystemName") String fileSystemName,
                                    @PathParam("nodeId") String nodeId) {
        appDataBean.getProjectFile(fileSystemName, nodeId, ProjectFile.class, ProjectCase.class)
                .invalidateNetworkCache();
        return Response.ok().build();
    }
}
