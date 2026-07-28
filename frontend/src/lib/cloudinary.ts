import { utils_service } from "@/context/AppContext";

export function getResumeDownloadUrl(
  url: string,
  filename = "resume"
) {
  const safeFilename = encodeURIComponent(
    filename.replace(/\s+/g, "_")
  );

  return `${utils_service}/api/utils/download?url=${encodeURIComponent(
    url
  )}&filename=${safeFilename}`;
}