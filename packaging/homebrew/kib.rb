# Homebrew formula for kib, filled in by the release workflow (@VERSION@, @SHA_*@, @REPO@)
# and pushed to the <owner>/homebrew-tap tap:  brew install <owner>/tap/kib
class Kib < Formula
  desc "Small, fast, Kubernetes-compatible control plane and node agent in one binary"
  homepage "https://github.com/@REPO@"
  version "@VERSION@"
  license "Apache-2.0"

  on_macos do
    on_intel do
      url "https://github.com/@REPO@/releases/download/v@VERSION@/kib-@VERSION@-darwin-amd64.tar.gz"
      sha256 "@SHA_DARWIN_AMD64@"
    end
    on_arm do
      url "https://github.com/@REPO@/releases/download/v@VERSION@/kib-@VERSION@-darwin-arm64.tar.gz"
      sha256 "@SHA_DARWIN_ARM64@"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/@REPO@/releases/download/v@VERSION@/kib-@VERSION@-linux-amd64.tar.gz"
      sha256 "@SHA_AMD64@"
    end
    on_arm do
      url "https://github.com/@REPO@/releases/download/v@VERSION@/kib-@VERSION@-linux-arm64.tar.gz"
      sha256 "@SHA_ARM64@"
    end
  end

  def install
    bin.install "kib"
  end

  def caveats
    on_macos do
      <<~EOS
        On macOS kib is the client (kib tui, kib apply, kib convert) and the control plane
        (kib server). The node (kib node, kib serve, kib pull) needs Linux: run it on a
        Linux host or VM and point it at the server.
      EOS
    end
  end

  test do
    assert_match "kib #{version}", shell_output("#{bin}/kib version")
  end
end
