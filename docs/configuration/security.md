---
layout: default
---
(security)=
# Security
The `security` module is used by the [AFS](../data/storage) web-server to define the authentication token validity.

## Optional properties

**skip-token-validity-check**  
The `skip-token-validity-check` property defines whether the check of the token validity is skipped or not. The default value of this property is `false`. **Deprecated**. With `false` every request to
afs-network-server is rejected (401). Set `true` only once your own authentication protects the endpoints.

**allow-groovy-scripts-evaluation**  
The `allow-groovy-scripts-evaluation` property defines whether the evaluation of the Groovy scripts is enabled or not. The default value of this property is `false`. Beware: this enables arbitrary code execution for any caller able
to reach the endpoint. Enable only behind authentication & for trusted callers.

**token-validity**  
The `token-validity` property defines the validity of the connection token in minutes. The default value of this property is `3600` minutes. **Deprecated**: unused.
 
## Examples

**YAML configuration:**
```yaml
security:
    skip-token-validity-check: true
    allow-groovy-scripts-evaluation: true
    token-validity: 3600
```

**XML configuration:**
```xml
<security>
    <skip-token-validity-check>true</skip-token-validity-check>
    <allow-groovy-scripts-evaluation>true</allow-groovy-scripts-evaluation>
    <token-validity>3600</token-validity>
</security>
```
