import { msg, useGT, useMessages } from "gt-react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import { SettingsSection } from "./components/SettingsSection";
import { SettingsScreen } from "./components/SettingsScreen";

export function SettingsFollowUpRouteScreen() {
  const gt = useGT();
  const m = useMessages();
  return (
    <SettingsScreen title={gt`Chat`}>
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        className="flex-1"
        contentContainerClassName="gap-3 px-5 pt-4"
      >
        <SettingsSection title={gt`While the agent is running`}>
          <Text className="px-2 text-sm text-foreground-muted">
            {m(
              msg(
                "Your message joins the queue first. If it can still steer the current turn, it does. Otherwise it keeps its place.",
              ),
            )}
          </Text>
        </SettingsSection>
      </ScrollView>
    </SettingsScreen>
  );
}
