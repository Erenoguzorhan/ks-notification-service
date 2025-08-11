const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-userRegistrationConfirmation-group`,
});

const userRegistrationConfirmationListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "authService.user.created",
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
          types: ["email"],
          isStored: true,
          template: "userRegistrationConfirmationTemplate",
          metadata: {
            ...notice,
            actionDeepLink: "&#39;/dashboard&#39;",
            actionText: "&#39;Go to your dashboard&#39;",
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
        console.error("authService.user.created ", error);
      }
    },
  });
};

module.exports = userRegistrationConfirmationListener;
