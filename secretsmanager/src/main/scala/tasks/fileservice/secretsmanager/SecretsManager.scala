package tasks.fileservice.secretsmanager

import cats.effect._
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider
import software.amazon.awssdk.regions.providers.DefaultAwsRegionProviderChain
import software.amazon.awssdk.services.secretsmanager.SecretsManagerAsyncClient
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest

object SecretsManager {

  private def makeClientResource(
      regionProfileName: Option[String]
  ): Resource[IO, SecretsManagerAsyncClient] =
    Resource.make(IO {
      val regionChain = DefaultAwsRegionProviderChain.builder()
      val region = regionProfileName
        .foldLeft(regionChain)((acc, name) => acc.profileName(name))
        .build
        .getRegion()
      SecretsManagerAsyncClient
        .builder()
        .credentialsProvider(DefaultCredentialsProvider.create())
        .region(region)
        .build()
    })(client => IO(client.close()))

  private def fetchEncryptionKeyHex(
      client: SecretsManagerAsyncClient,
      secretId: String
  ): IO[String] =
    IO.fromCompletableFuture(
      IO(
        client.getSecretValue(
          GetSecretValueRequest.builder().secretId(secretId).build()
        )
      )
    ).map(_.secretString())

  def encryptionKeyHex(
      secretId: String,
      regionProfileName: Option[String]
  ): Resource[IO, String] =
    makeClientResource(regionProfileName).evalMap(client =>
      fetchEncryptionKeyHex(client, secretId)
    )

}
