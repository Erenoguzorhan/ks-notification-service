const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-languagePreferenceChanged-group`,
});

const languagePreferenceChangedListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "localizationService.userLanguagePreference.updated",
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        console.log(
          `Received message on ${topic}: ${message.value.toString()}`,
        );

        const notice = JSON.parse(message.value.toString());

        const mappedData = {
          types: ["inApp"],
          isStored: true,
          template: "languagePreferenceChangedTemplate",
          metadata: {
            ...notice,
            actionDeepLink: "&#39;/profile/localization&#39;",
            actionText: "&#39;Change Language Settings&#39;",
          },
        };

        const dataViewId = notice.id;
        const dataSource = await getDocument(
          "ks_userDashboardView",
          dataViewId,
        );

        this.dataSource = dataSource.source;
        mappedData.metadata = {
          ...mappedData.metadata,
          dataSource: dataSource.source,
        };

        const targetuser = mappedData.metadata.dataSource["id"];
        mappedData.to = targetuser;
        await notificationService.sendNotification(mappedData);
      } catch (error) {
        console.error(
          "localizationService.userLanguagePreference.updated ",
          error,
        );
      }
    },
  });
};

module.exports = languagePreferenceChangedListener;
