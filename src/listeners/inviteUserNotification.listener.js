const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-inviteUserNotification-group`,
});

const inviteUserNotificationListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "adminService.invitation.created",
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
          template: "inviteUserNotificationTemplate",
          metadata: {
            ...notice,
            actionDeepLink: "&#39;/register?invite=&#39;+inviteCode",
            actionText: "&#39;Register Now&#39;",
          },
        };

        const dataViewId = notice.id;
        const dataSource = await getDocument(
          "ks_invitationDetailView",
          dataViewId,
        );

        this.dataSource = dataSource.source;
        mappedData.metadata = {
          ...mappedData.metadata,
          dataSource: dataSource.source,
        };

        const targetinvitedUser = mappedData.metadata.dataSource["email"];
        mappedData.to = targetinvitedUser;
        await notificationService.sendNotification(mappedData);
      } catch (error) {
        console.error("adminService.invitation.created ", error);
      }
    },
  });
};

module.exports = inviteUserNotificationListener;
