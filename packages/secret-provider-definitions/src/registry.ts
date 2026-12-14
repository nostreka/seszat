import { makeSecretProviderDefinitionRegistry } from "@seszat/secret-provider-core/shared/definition";
import * as OnePassword from "@seszat/secret-provider-onepassword/shared/definition";

export const builtInSecretProviderDefinitions = makeSecretProviderDefinitionRegistry([
  OnePassword.definition,
]);
